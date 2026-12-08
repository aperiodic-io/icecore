use super::*;
use icecore_wire::proto::LogId;
use proptest::prelude::*;

/// A name the door takes (`named`), of 1 to 40 characters: any but control ones (`/`, `%`,
/// spaces, `.`, any script), no `..` segment, none of the nodes' own (`__`, the ledger's
/// `_usage/`). Built so, not filtered: a filter of any non-NUL string rejected most draws
/// and aborted the property at random (CI run 47255214507: 1024 global rejects to 248).
pub(crate) fn stream_name() -> impl Strategy<Value = String> {
    "[^\\x00-\\x1f\\x7f]{1,40}".prop_map(|n| {
        let n = (n.split('/'))
            .map(|s| if s == ".." { "._." } else { s })
            .collect::<Vec<_>>()
            .join("/");
        if n.starts_with('_') {
            format!("a{n}")
        } else {
            n
        }
    })
}

/// Why: a name the nodes cannot store (over `proto::MAX_NAME` bytes) was routed here
/// up to 512 bytes: its append failed in the writer's flush and was answered 503, "try
/// again", for something that can never work. It is no stream at this door (404).
#[test]
fn a_name_longer_than_the_nodes_store_is_no_stream_here() {
    let path = |n: usize| format!("/v1/streams/{}/events", "a".repeat(n));
    let most = icecore_wire::proto::MAX_NAME;
    assert_eq!(route(&Method::POST, &path(most + 1)), None);
    assert_eq!(
        route(&Method::POST, &path(most)),
        Some(Route::Append("a".repeat(most)))
    );
}

/// Why: a stream's name goes into logs, headers (a share's claims, a cursor) and the
/// paths an operator reads: one with a control character (`\r`, `\n`) or a `..` segment
/// is no stream at this door, in any request, however it is spelled on the way (P1:
/// `named` took both; failed first: `a\r\nb` and `a/../b` were streams).
#[test]
fn a_name_with_a_control_character_or_a_dot_dot_segment_is_no_stream_here() {
    for bad in [
        "a\r\nb", "a\nb", "a\tb", "a\x7fb", "a\x1bb", "a/../b", "..", "../a", "a/..",
    ] {
        assert_eq!(named(bad.into()), None, "{bad:?}");
        let path = format!("/v1/streams/{}/events", percent_encode(bad));
        assert_eq!(route(&Method::POST, &path), None, "{bad:?}");
    }
    for good in ["a/b", "a..b", "a/.../b", "a/.b", "acme/session-1", "é/ü"] {
        assert_eq!(named(good.into()), Some(good.into()), "{good:?}");
    }
}

/// Why: a position names a log per writer start the reader has read, and a node takes
/// a cursor of at most `MAX_CURSOR_LOGS` of them. One over it was sent on to the nodes
/// to be refused there; and the token was cut at 64 KiB, about 1,400 logs of short
/// names, so a position the readers' fold had not yet folded (it folds from a quarter
/// of the cap) was refused as "not a position" (an earlier change's follow-ups). A position
/// is refused here, saying why, past either cap; one at it is taken.
#[test]
fn a_position_is_taken_up_to_what_a_node_takes_and_refused_past_it_saying_so() {
    for short in 0..3 {
        use icecore_wire::proto::{MAX_CURSOR_LOGS, MAX_NAME};
        let token = |logs: &[(String, u64)]| {
            let wire: WireCursor = logs.iter().map(|(w, e)| (w.clone(), *e, 0)).collect();
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&wire).unwrap())
        };
        let named = |n: usize| {
            (0..n as u64)
                .map(|e| ("w".repeat(1 + short), e))
                .collect::<Vec<_>>()
        };
        let at = parse_cursor(&token(&named(MAX_CURSOR_LOGS)), "s");
        assert_eq!(at.map(|c| c.len()), Ok(MAX_CURSOR_LOGS));
        let over = parse_cursor(&token(&named(MAX_CURSOR_LOGS + 1)), "s").unwrap_err();
        assert!(
            over.contains(&format!("at most {MAX_CURSOR_LOGS} writer logs")),
            "{}",
            over
        );
        // a token of exactly the byte cap (long names: fewer logs than the cap), and one more
        let json = MAX_CURSOR_BYTES / 4 * 3;
        let mut logs = vec![];
        let size = |logs: &[(String, u64)]| {
            serde_json::to_vec(&logs.iter().map(|(w, e)| (w, e, 0)).collect::<Vec<_>>())
                .unwrap()
                .len()
        };
        while json - size(&logs) > 2 * MAX_NAME {
            logs.push(("x".repeat(200 + short), logs.len() as u64));
        }
        let e = logs.len() as u64;
        logs.push((String::new(), e));
        let left = json - size(&logs);
        logs.last_mut().unwrap().0 = "y".repeat(left);
        let exact = token(&logs);
        assert_eq!(exact.len(), MAX_CURSOR_BYTES);
        assert_eq!(parse_cursor(&exact, "s").map(|c| c.len()), Ok(logs.len()));
        let over = parse_cursor(&format!("{exact}A"), "s").unwrap_err();
        assert!(
            over.contains(&format!("at most {MAX_CURSOR_BYTES} bytes")),
            "{}",
            over
        );
    }
}

/// Why: a client branches on what the door refused, and two refusals can share a status
/// (an idempotency-key conflict and a fenced owner are both 409; a typo and a deleted
/// stream both 404). Each status the door answers with names its own `code`, and the
/// reserved owner codes are none of them (the design notes, decision 1).
#[test]
fn each_refusal_s_status_names_its_code() {
    // (as an error, which a fork's charge for a batch is: its status and its body)
    let r = refuse_as(
        StatusCode::CONFLICT,
        code::EXISTS,
        "why",
        serde_json::Value::Null,
    );
    let said = r.to_string();
    assert!(
        said.contains("409") && said.contains("exists") && said.contains("why"),
        "{said}"
    );
    let table = [
        (StatusCode::BAD_REQUEST, "bad_request"),
        (StatusCode::UNAUTHORIZED, "unauthorized"),
        (StatusCode::FORBIDDEN, "forbidden"),
        (StatusCode::NOT_FOUND, "not_found"),
        (StatusCode::REQUEST_TIMEOUT, "timeout"),
        (StatusCode::CONFLICT, "conflict"),
        (StatusCode::LENGTH_REQUIRED, "length_required"),
        (StatusCode::PAYLOAD_TOO_LARGE, "too_large"),
        (StatusCode::TOO_MANY_REQUESTS, "rate_limited"),
        (StatusCode::BAD_GATEWAY, "bad_gateway"),
        (StatusCode::SERVICE_UNAVAILABLE, "unavailable"),
        (StatusCode::INSUFFICIENT_STORAGE, "quota"),
    ];
    for (status, want) in table {
        assert_eq!(code_of(status), want, "{status}");
    }
    assert_eq!(code_of(StatusCode::IM_A_TEAPOT), code::ERROR);
    let named: std::collections::HashSet<_> = table.iter().map(|(_, c)| *c).collect();
    let owner = [
        code::FENCED,
        code::DELETED,
        code::RECLAIM,
        code::SEQ_MISMATCH,
    ];
    for reserved in owner {
        assert!(!named.contains(reserved), "{reserved}");
    }
    assert_eq!(owner, ["fenced", "deleted", "reclaim", "seq_mismatch"]);
}

/// Why: an event of `MAX_EVENT` bytes is taken over HTTP, by the append route and by the
/// door's other routes alike (`too_large`); one byte more is the SDK's (413).
#[test]
fn an_event_of_the_most_bytes_is_taken_and_one_more_is_not() {
    assert!(too_large(MAX_EVENT).is_ok());
    let Err(Refusal(status, body)) = too_large(MAX_EVENT + 1) else {
        panic!("an event over MAX_EVENT taken")
    };
    assert_eq!(
        (status, body["code"].as_str()),
        (StatusCode::PAYLOAD_TOO_LARGE, Some("too_large"))
    );
}

proptest! {
    /// Why: a stream's name is a tenant's to choose, and it travels in a path. Whatever
    /// the name, the path made of it must come back as that stream and that request,
    /// and never as another's.
    #[test]
    fn a_stream_s_path_comes_back_as_that_stream_and_that_request(name in stream_name()) {
        prop_assert!(named(name.clone()).is_some(), "{:?}", name);
        let path = format!("/v1/streams/{}", percent_encode(&name));
        prop_assert_eq!(percent_decode(&percent_encode(&name)), Some(name.clone()));
        let events = format!("{path}/events");
        let tail = format!("{path}/tail");
        prop_assert_eq!(route(&Method::POST, &events), Some(Route::Append(name.clone())));
        prop_assert_eq!(route(&Method::GET, &events), Some(Route::Read(name.clone())));
        prop_assert_eq!(route(&Method::GET, &tail), Some(Route::Tail(name.clone())));
        prop_assert_eq!(route(&Method::DELETE, &path), Some(Route::Delete(name.clone())));
        prop_assert_eq!(route(&Method::PUT, &events), None);
        let claim = format!("{path}/claim");
        prop_assert_eq!(route(&Method::POST, &claim), Some(Route::Claim(name.clone())));
        prop_assert_eq!(route(&Method::GET, &claim), None);
        let fork = format!("{path}/fork");
        prop_assert_eq!(route(&Method::POST, &fork), Some(Route::Fork(name.clone())));
        let (ckpt, handoff) = (format!("{path}/checkpoint"), format!("{path}/handoff"));
        prop_assert_eq!(route(&Method::POST, &ckpt), Some(Route::Checkpoint(name.clone())));
        prop_assert_eq!(route(&Method::POST, &handoff), Some(Route::Handoff(name.clone())));
        prop_assert_eq!(route(&Method::GET, &ckpt), None);
        let share = format!("{path}/share");
        prop_assert_eq!(route(&Method::POST, &share), Some(Route::Share(name.clone())));
        prop_assert_eq!(route(&Method::GET, &share), None);
        let digest = format!("{path}/digest");
        prop_assert_eq!(route(&Method::GET, &digest), Some(Route::Digest(name.clone())));
        prop_assert_eq!(route(&Method::POST, &digest), None);
        let export = format!("{path}/export");
        prop_assert_eq!(route(&Method::GET, &export), Some(Route::Export(name.clone())));
        prop_assert_eq!(route(&Method::POST, &export), None);
    }

    /// Why: a read of a deleted stream must say deleted, not "try again", and a read that
    /// failed otherwise must not say deleted: a claim above an earlier delete's floor (a
    /// name used again) is no deleted stream. Whatever the epochs: a floor above the
    /// claim's is 404 `deleted` with that floor; one at or below it, or none known, is the
    /// failure's own refusal.
    #[test]
    fn a_failed_owner_s_read_says_deleted_only_above_its_claim(epoch in 1..u64::MAX, by in 0..u64::MAX) {
        let failed = || icecore_client::Error::new(std::io::Error::other("node 0 holds nothing at 0"));
        let above = epoch.saturating_add(by.max(1));
        let Refusal(status, body) = read_refusal(&failed(), Ok(above), epoch);
        prop_assert_eq!((status, body["deleted_below"].as_u64()), (StatusCode::NOT_FOUND, Some(above)));
        for floor in [Ok(epoch), Ok(epoch.saturating_sub(by)), Err(icecore_client::Error::new(std::io::Error::other("no node")))] {
            let Refusal(status, body) = read_refusal(&failed(), floor, epoch);
            prop_assert_eq!((status, body["code"].as_str()), (StatusCode::SERVICE_UNAVAILABLE, Some(code::UNAVAILABLE)));
        }
    }

    /// Why: an owner's refusal is what its client branches on: a newer owner (stop, or
    /// claim again), a delete (the session is gone), or a fault (try again). Whatever the
    /// epochs, a fence is 409 `fenced` with the newer epoch, a delete 404 `deleted` with
    /// its floor, and anything else 503.
    #[test]
    fn an_owner_s_refusal_says_its_code_and_epoch(e in any::<u64>(), ctx in ".{0,20}") {
        let says = |r: OwnerRefused| owner_refusal(&icecore_client::Error::new(r));
        let Refusal(status, body) = says(OwnerRefused::Fenced(e));
        prop_assert_eq!(status, StatusCode::CONFLICT);
        prop_assert_eq!(body["code"].as_str(), Some(code::FENCED));
        prop_assert_eq!(body["epoch"].as_u64(), Some(e));
        let Refusal(status, body) = says(OwnerRefused::Deleted(e));
        prop_assert_eq!(status, StatusCode::NOT_FOUND);
        prop_assert_eq!(body["code"].as_str(), Some(code::DELETED));
        prop_assert_eq!(body["deleted_below"].as_u64(), Some(e));
        let other = icecore_client::Error::new(std::io::Error::other(ctx.clone()));
        for other in [icecore_client::Error::new(OwnerRefused::Malformed), other] {
            let Refusal(status, body) = owner_refusal(&other);
            prop_assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            prop_assert_eq!(body["code"].as_str(), Some(code::UNAVAILABLE));
        }
    }

    /// Why: `from_time` is a stranger's string. Any count of microseconds comes back
    /// as the millisecond the nodes log at (floored: the time's own millisecond is in);
    /// anything else (a sign, a fraction, an exponent, past u64) is no time, never another.
    #[test]
    fn a_time_is_microseconds_as_digits_and_anything_else_is_none(us in any::<u64>(), junk in prop_oneof!["[-+0-9e. a-z]{0,24}", "[-+]?[0-9]{1,6}"]) {
        prop_assert_eq!(from_time_ms(&us.to_string()), Some(us / 1000));
        prop_assert_eq!(from_time_ms(&format!("00{us}")), Some(us / 1000));
        match from_time_ms(&junk) {
            Some(ms) => {
                prop_assert!(!junk.is_empty() && junk.bytes().all(|b| b.is_ascii_digit()));
                prop_assert_eq!(ms, junk.parse::<u64>().unwrap() / 1000);
            }
            None => prop_assert!(junk.is_empty() || !junk.bytes().all(|b| b.is_ascii_digit()) || junk.parse::<u64>().is_err()),
        }
    }

    /// Why: a path is a stranger's bytes. Any path is a request this door knows or none:
    /// never a panic, never a stream with no name, a NUL or the nodes' own prefix.
    #[test]
    fn any_path_is_a_request_of_a_nameable_stream_or_none(path in ".{0,60}", m in 0usize..4) {
        let method = [Method::GET, Method::POST, Method::DELETE, Method::PUT][m].clone();
        match route(&method, &path) {
            Some(Route::Append(s) | Route::Read(s) | Route::Tail(s) | Route::Delete(s) | Route::Claim(s) | Route::Fork(s) | Route::Checkpoint(s) | Route::Handoff(s) | Route::Share(s) | Route::Export(s) | Route::Digest(s) | Route::Position(s) | Route::Commit(s)) => {
                prop_assert!(!s.is_empty() && s.len() <= MAX_NAME);
                prop_assert!(!s.contains('\0') && !s.starts_with("__"));
            }
            Some(Route::List) => prop_assert_eq!(path, "/v1/streams"),
            Some(Route::Usage) => prop_assert_eq!(path, "/v1/usage"),
            Some(Route::Traces) => prop_assert!(path == "/v1/traces" && m == 1),
            Some(Route::Logs) => prop_assert!(path == "/v1/logs" && m == 1),
            Some(Route::AguiPost(t, input) | Route::AguiTail(t, input)) => {
                prop_assert!(crate::agui::thread_ok(&t) && m < 2);
                prop_assert_eq!(crate::agui::route(&path), Some((t, input)));
            }
            None => {}
        }
    }

    /// Why: a position leaves the service in a URL or an SSE id and comes back from a
    /// stranger. What comes back as given must be the position it was; anything else is
    /// refused or is some position of this stream, never a panic.
    #[test]
    fn a_position_s_token_comes_back_as_the_position_and_any_other_string_as_one_or_none(
        logs in prop::collection::btree_map(("[a-z]{1,6}", 0u64..5), 0u64..1000, 0..5),
        junk in ".{0,80}",
    ) {
        let cursor: Cursor = (logs.into_iter())
            .map(|((writer, epoch), next)| (LogId { stream: "s".into(), writer, epoch }, next))
            .collect();
        let token = cursor_token(&cursor, "s");
        prop_assert!(token.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'));
        prop_assert_eq!(parse_cursor(&token, "s"), Ok(cursor));
        if let Ok(c) = parse_cursor(&junk, "s") {
            prop_assert!(c.keys().all(|l| l.stream == "s"));
        }
        prop_assert_eq!(parse_cursor("", "s"), Ok(Cursor::new()));
    }

    /// Why: an event's body is any bytes, and JSON holds text. Whatever the bytes, the
    /// reader must get them back exactly; and text must travel as text, since base64
    /// would add a third to every model request sent back.
    #[test]
    fn an_event_s_body_comes_back_from_its_json_whatever_its_bytes(
        body in prop::collection::vec(any::<u8>(), 0..200),
        text in ".{0,100}",
    ) {
        let event = |payload: Vec<u8>| Event {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
            seq: 2,
            event_time_us: 3,
            payload: payload.into(),
        };
        let v = event_json(&event(body.clone()));
        prop_assert_eq!(event_body(&v), Some(body.clone()));
        prop_assert_eq!(v.get("text").is_some(), std::str::from_utf8(&body).is_ok());
        // through its text, as a client reads it
        let v: serde_json::Value = serde_json::from_str(&event_json(&event(text.clone().into_bytes())).to_string()).unwrap();
        prop_assert_eq!(v["text"].as_str(), Some(text.as_str()));
        prop_assert_eq!((v["writer"].as_str(), v["epoch"].as_u64(), v["seq"].as_u64()), (Some("w"), Some(1), Some(2)));
    }

    /// Why: the key is the batch an encoded event is stored as. A writer of any name
    /// (colons too) and any epoch and sequence must come back as they were; any other
    /// string is a key of a nameable writer or none, and never a panic.
    #[test]
    fn an_idempotency_key_comes_back_as_its_batch_and_any_other_string_as_one_or_none(
        writer in "[^\\x00]{1,40}", epoch: u64, seq: u64, any in ".{0,60}",
    ) {
        let key = format!("{writer}:{epoch}:{seq}");
        prop_assert_eq!(idempotency_key(&key), Some((writer.clone(), epoch, seq)));
        if let Some((w, _, _)) = idempotency_key(&any) {
            prop_assert!(!w.is_empty() && w.len() <= MAX_NAME && any.starts_with(&w));
        }
        let most = "w".repeat(MAX_NAME);
        let key = format!("{most}:{epoch}:{seq}");
        prop_assert_eq!(idempotency_key(&key), Some((most.clone(), epoch, seq)));
        prop_assert_eq!(idempotency_key(&format!("w{key}")), None);
        for bad in [format!(":{epoch}:{seq}"), format!("w:{seq}"), format!("{writer}:x:{seq}")] {
            prop_assert_eq!(idempotency_key(&bad), None, "{}", bad);
        }
    }

    /// Why: the `code` is added to bodies clients already parse. Whatever the status and
    /// the words, the body keeps `error` as the door said it, and says the status's code.
    #[test]
    fn a_refusal_s_body_keeps_its_words_and_says_its_code(status in 400u16..600, why in ".{0,60}") {
        let status = StatusCode::from_u16(status).unwrap();
        let body = refusal_body(status, &why);
        prop_assert_eq!(body["error"].as_str(), Some(why.as_str()));
        prop_assert_eq!(body["code"].as_str(), Some(code_of(status)));
        prop_assert_eq!(body.as_object().map(|o| o.len()), Some(2));
    }

    /// Why: a query is a stranger's bytes too: its parameters decode or the request is
    /// refused, and a `+` is a space as a form sends it.
    #[test]
    fn a_query_s_parameters_decode_or_it_is_refused(k in "[a-z]{1,5}", v in "[^\\x00]{0,20}") {
        let q = format!("{k}={}&other=1+2", percent_encode(&v).replace('/', "%2F"));
        let got = params(&q).unwrap();
        prop_assert_eq!(got.get(&k), Some(&v));
        prop_assert_eq!(got.get("other").map(String::as_str), Some("1 2"));
        prop_assert_eq!(params("a=%zz"), None);
        prop_assert_eq!(params("a=%f"), None);
        prop_assert_eq!(params("").map(|p| p.len()), Some(0));
    }
}
