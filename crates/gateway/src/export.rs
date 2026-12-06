//! A stream as rows for eval tools (the design notes), JSON Lines: what
//! `GET /v1/streams/{stream}/export` streams and `icecore export` prints.
//!
//! - **`jsonl`, a row an event**: `stream`, `writer`, `epoch`, `seq`, `time_us` (event time,
//!   µs since 1970) and the body: `payload`, the body itself where it is JSON on one line (a
//!   model call, a tool result), byte for byte; else `text` where it is UTF-8; else `base64`.
//!   An owned stream's rows are its owner's log: writer `__owner`, `epoch` the claim's, `seq`
//!   the event's dense offset. It is what a reader reads: an owner's newest event once the
//!   owner told the nodes it is acknowledged, just after its ack (the design notes, F1-1).
//! - **`calls`, a row a model call** of a stream the proxy recorded (the design notes): `call`,
//!   `upstream`, `path`, `request` (the provider's request: `model`, `messages`, `system`, as
//!   the chat formats have them), `status`, `answer` (the assistant's text, from the answer's
//!   deltas or its body) and `done`. A call is a row once its `end` is read; the calls with
//!   none by the export's end are rows then, `done` false, and so is the oldest open call
//!   once the export holds `MOST_OPEN` calls or `MOST_HELD` bytes of them.
//!   Limitation: text answers alone; tool calls' deltas (`input_json_delta`, `tool_calls`) when an
//!   eval asks for them.
//! - **To where the stream ended when the export began** (`Client::end`, taken first): events
//!   appended since are not rows, however fast a writer goes on, and event times (each
//!   writer's clock) cut nothing but `from_ms`/`to_ms`.
//!   A client that stops reading holds its tail's place until the door drops it, as a tail
//!   does (`Config::write_timeout_ms`).
//! - **No Parquet**: the arrow and parquet crates are a large build for one format, and
//!   `duckdb -c "COPY (FROM read_json('s.jsonl')) TO 's.parquet'"` (or `pandas.read_json(lines=True)`)
//!   makes it from the rows (docs/QUICKSTART.md).
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use icecore_wire::proto::Event;
use std::collections::BTreeMap;

/// What `format=` asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    Jsonl,
    Calls,
}

impl Format {
    /// `format=`'s value (none: `jsonl`).
    pub fn parse(s: Option<&str>) -> Option<Format> {
        match s.unwrap_or("jsonl") {
            "jsonl" => Some(Format::Jsonl),
            "calls" => Some(Format::Calls),
            _ => None,
        }
    }
}

/// An event's row, with its newline.
pub fn row(e: &Event) -> String {
    let mut v = serde_json::json!({
        "stream": e.stream, "writer": e.writer, "epoch": e.epoch, "seq": e.seq,
        "time_us": e.event_time_us,
    });
    let body = &e.payload[..];
    // JSON on one line goes in as it is: a line is a row
    let json = !body.contains(&b'\n')
        && !body.contains(&b'\r')
        && serde_json::from_slice::<serde::de::IgnoredAny>(body).is_ok();
    match std::str::from_utf8(body) {
        Ok(text) if json => {
            let head = v.to_string();
            return format!("{},\"payload\":{text}}}\n", &head[..head.len() - 1]);
        }
        Ok(text) => v["text"] = text.into(),
        Err(_) => v["base64"] = STANDARD.encode(body).into(),
    }
    format!("{v}\n")
}

/// Bytes of calls an export holds open at most: their requests, and their answers' text.
pub const MOST_HELD: usize = 64 << 20;
/// Calls an export holds open at most.
pub const MOST_OPEN: usize = 1024;

/// The calls of a recording read so far, until each ends, held to `most_bytes` and
/// `most_calls`: past either the oldest is put out as a row, `done` false, and what comes of
/// it later is passed over, as of a call whose request the export did not read.
pub struct Calls {
    open: BTreeMap<String, Call>,
    held: usize,
    next: u64,
    most_bytes: usize,
    most_calls: usize,
}

/// An open call: its row so far, its request's body, its answer's text (from the event
/// streams' deltas, as they come) and the pieces of an answer that is no event stream.
struct Call {
    first: u64,
    row: serde_json::Value,
    request: String,
    answer: String,
    raw: String,
}

impl Call {
    fn bytes(&self) -> usize {
        self.request.len() + self.answer.len() + self.raw.len()
    }

    fn finish(mut self, done: serde_json::Value) -> String {
        let request = serde_json::from_str(&self.request).unwrap_or(self.request.into());
        self.row["request"] = request;
        self.row["answer"] = (self.answer + &answer(&self.raw)).into();
        self.row["done"] = done;
        format!("{}\n", self.row)
    }
}

impl Default for Calls {
    fn default() -> Calls {
        Calls::new(MOST_HELD, MOST_OPEN)
    }
}

impl Calls {
    pub fn new(most_bytes: usize, most_calls: usize) -> Calls {
        Calls {
            open: BTreeMap::new(),
            held: 0,
            next: 0,
            most_bytes,
            most_calls,
        }
    }

    /// Takes the recording's next event: the rows it makes (the call it ends, or those it
    /// put out). An event that is not a step of an open call's, or a request, is passed over.
    pub fn add(&mut self, e: &Event) -> Vec<String> {
        let Ok(v) = serde_json::from_slice::<serde_json::Value>(&e.payload) else {
            return vec![];
        };
        let (Some(call), Some(kind)) = (v["call"].as_str(), v["type"].as_str()) else {
            return vec![];
        };
        let mut out = vec![];
        if kind == "request" {
            // (an id seen again: the call before it is put out as it is)
            out.extend(self.close(call, false.into()));
            let body = v["body"].as_str().unwrap_or_default();
            let row = serde_json::json!({
                "stream": e.stream, "call": call, "upstream": v["upstream"], "path": v["path"],
                "status": null,
            });
            let c = Call {
                first: self.next,
                row,
                request: body.into(),
                answer: String::new(),
                raw: String::new(),
            };
            (self.next, self.held) = (self.next + 1, self.held + c.bytes());
            self.open.insert(call.into(), c);
        } else if kind == "end" {
            out.extend(self.close(call, v["done"].clone()));
        } else if let Some(c) = self.open.get_mut(call) {
            match (kind, v["text"].as_str()) {
                ("response", _) => c.row["status"] = v["status"].clone(),
                // an event stream's text as it comes; anything else whole, to the end
                ("body", Some(text)) if text.lines().any(|l| l.starts_with("data:")) => {
                    let said = answer(text);
                    self.held += said.len();
                    c.answer += &said;
                }
                ("body", Some(text)) => {
                    self.held += text.len();
                    c.raw += text;
                }
                _ => {}
            }
        }
        // Limitation: the oldest found by a look at every open call; an order kept if exports
        // hold thousands
        while self.open.len() > self.most_calls || self.held > self.most_bytes {
            let oldest = (self.open.iter())
                .min_by_key(|(_, c)| c.first)
                .map(|(k, _)| k.clone());
            out.extend(oldest.and_then(|k| self.close(&k, false.into())));
        }
        out
    }

    /// The row of `call` if it is open, which it no longer is.
    fn close(&mut self, call: &str, done: serde_json::Value) -> Option<String> {
        let c = self.open.remove(call)?;
        self.held -= c.bytes();
        Some(c.finish(done))
    }

    /// The rows of the calls that never ended, `done` false.
    pub fn rest(self) -> Vec<String> {
        let mut open: Vec<Call> = self.open.into_values().collect();
        open.sort_by_key(|c| c.first);
        open.into_iter().map(|c| c.finish(false.into())).collect()
    }
}

/// The assistant's text in an answer as the provider sent it: the text deltas of an event
/// stream (Anthropic's `delta.text`, OpenAI's `choices[0].delta.content`), or of a body
/// (Anthropic's `content[].text`, OpenAI's `choices[0].message.content`).
pub fn answer(body: &str) -> String {
    let text = |v: &serde_json::Value| -> String {
        let anthropic = (v["content"].as_array().into_iter().flatten())
            .filter_map(|c| c["text"].as_str())
            .collect::<String>();
        let delta = v["delta"]["text"].as_str();
        let choice = &v["choices"][0];
        let openai = choice["delta"]["content"].as_str();
        let openai = openai.or(choice["message"]["content"].as_str());
        anthropic + delta.or(openai).unwrap_or_default()
    };
    if let Ok(v) = serde_json::from_str(body) {
        return text(&v);
    }
    (body.lines())
        .filter_map(|l| l.strip_prefix("data:"))
        .filter_map(|d| serde_json::from_str(d.trim()).ok())
        .map(|v| text(&v))
        .collect()
}

#[cfg(test)]
mod props {
    use super::*;
    use bytes::Bytes;
    use proptest::prelude::*;

    /// The event a row stands for: the inverse of `row`.
    pub(crate) fn event_of(line: &str) -> Event {
        let v: serde_json::Value = serde_json::from_str(line).unwrap();
        let payload = match (v.get("payload"), v["text"].as_str(), v["base64"].as_str()) {
            // (the body itself, byte for byte: the text between `"payload":` and the row's end)
            (Some(_), _, _) => {
                let at = line.find("\"payload\":").unwrap() + "\"payload\":".len();
                line.as_bytes()[at..line.len() - 1].to_vec()
            }
            (None, Some(text), _) => text.as_bytes().to_vec(),
            (None, None, Some(b)) => STANDARD.decode(b).unwrap(),
            _ => panic!("a row with no body: {line}"),
        };
        Event {
            stream: v["stream"].as_str().unwrap().into(),
            writer: v["writer"].as_str().unwrap().into(),
            epoch: v["epoch"].as_u64().unwrap(),
            seq: v["seq"].as_u64().unwrap(),
            event_time_us: v["time_us"].as_u64().unwrap(),
            payload: Bytes::from(payload),
        }
    }

    fn json() -> impl Strategy<Value = serde_json::Value> {
        let leaf = prop_oneof![
            Just(serde_json::Value::Null),
            any::<bool>().prop_map(Into::into),
            any::<i64>().prop_map(Into::into),
            any::<f64>()
                .prop_filter("finite", |f| f.is_finite())
                .prop_map(Into::into),
            "[a-z \"\\\\\n\u{e9}]{0,12}".prop_map(Into::into),
        ];
        leaf.prop_recursive(3, 24, 4, |inner| {
            prop_oneof![
                prop::collection::vec(inner.clone(), 0..4).prop_map(Into::into),
                prop::collection::btree_map("[a-z]{1,4}", inner, 0..4)
                    .prop_map(|m| serde_json::Value::Object(m.into_iter().collect())),
            ]
        })
    }

    /// A body as sessions hold them: JSON compact (one line) and pretty (lines), text with
    /// newlines, and any bytes.
    fn body() -> impl Strategy<Value = Vec<u8>> {
        prop_oneof![
            json().prop_map(|v| serde_json::to_vec(&v).unwrap()),
            json().prop_map(|v| serde_json::to_vec_pretty(&v).unwrap()),
            json().prop_map(|v| format!(" {v}\t").into_bytes()),
            "[a-z{}\":, \n\r\t\u{e9}]{0,30}".prop_map(String::into_bytes),
            any::<Vec<u8>>(),
        ]
    }

    fn event() -> impl Strategy<Value = Event> {
        (
            "[a-z]{1,6}/[a-z0-9 _-]{1,10}",
            prop_oneof![Just("__owner".to_string()), "http-[0-9a-f]{4}"],
            any::<u64>(),
            any::<u64>(),
            any::<u64>(),
            body(),
        )
            .prop_map(|(stream, writer, epoch, seq, t, body)| Event {
                stream,
                writer,
                epoch,
                seq,
                event_time_us: t,
                payload: Bytes::from(body),
            })
    }

    proptest! {
        /// Why: an eval tool reads the export and not the stream, so what it reads must be the
        /// stream's events exactly: any events (a body of JSON, of text with newlines, or of
        /// any bytes) export to one line each, and parsed back are the events, bodies byte for
        /// byte. A body that is JSON on one line is the row's `payload` itself, as a tool
        /// reads it, not a string of it.
        #[test]
        fn an_export_parsed_back_is_the_stream_s_events(events in prop::collection::vec(event(), 0..12)) {
            let out: String = events.iter().map(row).collect();
            let lines: Vec<&str> = out.split_terminator('\n').collect();
            prop_assert_eq!(lines.len(), events.len());
            prop_assert!(out.is_empty() || out.ends_with('\n'));
            for (line, e) in lines.iter().zip(&events) {
                prop_assert_eq!(&event_of(line), e);
                // (JSON is UTF-8: `IgnoredAny` skips a string's bytes unchecked, so a body of
                // `"`, 0x80, `"` passes it, and is base64, as `row` makes it)
                let one_line_json = !e.payload.contains(&b'\n') && !e.payload.contains(&b'\r')
                    && std::str::from_utf8(&e.payload)
                        .is_ok_and(|t| serde_json::from_str::<serde::de::IgnoredAny>(t).is_ok());
                let v: serde_json::Value = serde_json::from_str(line).unwrap();
                prop_assert_eq!(v.get("payload").is_some(), one_line_json, "{}", line);
                if one_line_json {
                    let body: serde_json::Value = serde_json::from_slice(&e.payload).unwrap();
                    prop_assert_eq!(&v["payload"], &body);
                }
            }
        }

        /// Why: a recording interleaves its calls (an agent's calls overlap), and each call's
        /// row must be its own: its request, its status and its answer's text, whatever the
        /// order the calls' events come in. A call never ended is a row at the end, `done`
        /// false; an event that is not the proxy's is passed over.
        #[test]
        fn each_recorded_call_is_one_row_of_its_own_request_and_answer(
            calls in prop::collection::vec((any::<bool>(), 1..4usize, any::<bool>()), 1..5),
            order in prop::collection::vec(any::<prop::sample::Index>(), 0..40),
        ) {
            // each call's events, in its own order: request, response, its pieces, end
            let mut queues: Vec<Vec<serde_json::Value>> = calls.iter().enumerate().map(|(i, &(openai, pieces, ends))| {
                let call = format!("c{i}");
                let upstream = if openai { "openai" } else { "anthropic" };
                let body = format!("{{\"model\":\"m\",\"messages\":[{{\"role\":\"user\",\"content\":\"q{i}\"}}]}}");
                let mut q = vec![
                    serde_json::json!({"type": "request", "call": call, "upstream": upstream, "method": "POST", "path": "/v1/messages", "body": body}),
                    serde_json::json!({"type": "response", "call": call, "status": 200 + i, "headers": {}}),
                ];
                for p in 0..pieces {
                    let delta = if openai {
                        format!("data: {{\"choices\":[{{\"delta\":{{\"content\":\"w{p} \"}}}}]}}\n\n")
                    } else {
                        format!("event: content_block_delta\ndata: {{\"type\":\"content_block_delta\",\"delta\":{{\"type\":\"text_delta\",\"text\":\"w{p} \"}}}}\n\n")
                    };
                    q.push(serde_json::json!({"type": "body", "call": call, "text": delta}));
                }
                if ends {
                    q.push(serde_json::json!({"type": "end", "call": call, "done": true}));
                }
                q.reverse();
                q
            }).collect();
            let mut recording = vec![
                serde_json::json!({"note": "not the proxy's"}),
                serde_json::json!({"type": "note", "call": "unseen"}),
                // (a call whose request is not in the export: before its window, or foreign)
                serde_json::json!({"type": "body", "call": "unseen", "text": "data: {}\n\n"}),
                serde_json::json!({"type": "end", "call": "unseen", "done": true}),
            ];
            let n = queues.len();
            for at in order.iter().map(|i| i.index(n)).chain((0..n).cycle().take(40)) {
                recording.extend(queues[at].pop());
            }
            let mut fold = Calls::default();
            let mut rows = vec![];
            for (seq, v) in recording.iter().enumerate() {
                let e = Event {
                    stream: "acme/s".into(),
                    writer: "http-1".into(),
                    epoch: 1,
                    seq: seq as u64,
                    event_time_us: 0,
                    payload: Bytes::from(v.to_string()),
                };
                rows.extend(fold.add(&e));
            }
            rows.extend(fold.rest());
            prop_assert_eq!(rows.len(), calls.len());
            for line in &rows {
                prop_assert!(line.ends_with('\n') && line.matches('\n').count() == 1);
                let r: serde_json::Value = serde_json::from_str(line).unwrap();
                let i: usize = r["call"].as_str().unwrap()[1..].parse().unwrap();
                let (openai, pieces, ends) = calls[i];
                prop_assert_eq!(&r["stream"], "acme/s");
                prop_assert_eq!(&r["upstream"], if openai { "openai" } else { "anthropic" });
                prop_assert_eq!(&r["request"]["messages"][0]["content"], &serde_json::json!(format!("q{i}")));
                prop_assert_eq!(&r["status"], &serde_json::json!(200 + i));
                let said: String = (0..pieces).map(|p| format!("w{p} ")).collect();
                prop_assert_eq!(&r["answer"], &serde_json::json!(said));
                prop_assert_eq!(&r["done"], &serde_json::json!(ends));
            }
        }
    }

    proptest! {
        /// Why: a recording is a tenant's bytes, and calls that never end (a crash cut them,
        /// or a tenant sends requests alone) must not put the stream in the gateway's memory:
        /// the calls an export holds open are at most `most_calls`, their bytes at most
        /// `most_bytes` (or one call, whatever its size), the oldest put out first as a row
        /// `done` false. Every call is still one row, and an answer streamed in many pieces
        /// is held as its text, not as its pieces copied again at each one.
        #[test]
        fn calls_that_never_end_hold_the_export_to_its_bounds(
            calls in 1..40usize,
            pieces in 0..30usize,
            most_calls in 1..6usize,
            most_bytes in 300..5000usize,
        ) {
            let mut fold = Calls::new(most_bytes, most_calls);
            let (mut rows, mut seq) = (vec![], 0u64);
            let mut add = |fold: &mut Calls, v: serde_json::Value| {
                let e = Event {
                    stream: "acme/s".into(),
                    writer: "w".into(),
                    epoch: 1,
                    seq,
                    event_time_us: 0,
                    payload: Bytes::from(v.to_string()),
                };
                seq += 1;
                fold.add(&e)
            };
            for i in 0..calls {
                let call = format!("c{i}");
                let request = serde_json::json!({"type": "request", "call": call, "upstream": "anthropic", "method": "POST", "path": "/v1/messages", "body": format!("{{\"messages\":[\"{}\"]}}", "q".repeat(100))});
                rows.extend(add(&mut fold, request));
                for _ in 0..pieces {
                    let piece = "data: {\"delta\":{\"text\":\"word \"}}\n\n".repeat(4);
                    rows.extend(add(&mut fold, serde_json::json!({"type": "body", "call": call, "text": piece})));
                }
                prop_assert!(fold.open.len() <= most_calls);
                // what it holds is what its open calls hold, an event stream's as its text
                let open = fold.open.values();
                let holding = open.map(|c| c.request.len() + c.answer.len() + c.raw.len());
                prop_assert_eq!(fold.held, holding.sum::<usize>());
                prop_assert!(fold.open.values().all(|c| c.raw.is_empty()));
                prop_assert!(fold.held <= most_bytes || fold.open.len() == 1, "{} bytes held", fold.held);
            }
            rows.extend(fold.rest());
            let mut seen: Vec<usize> = (rows.iter())
                .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
                .inspect(|r| assert_eq!(r["done"], false))
                .map(|r| r["call"].as_str().unwrap()[1..].parse().unwrap())
                .collect();
            seen.sort();
            prop_assert_eq!(seen, (0..calls).collect::<Vec<_>>());
        }
    }

    /// Why: a call is put out when the export holds more than its bounds, not at them.
    #[test]
    fn calls_are_put_out_past_the_bounds_not_at_them() {
        let mut fold = Calls::new(10, 2);
        let mut add = |v: serde_json::Value| {
            let payload = Bytes::from(v.to_string());
            let e = Event {
                stream: "acme/s".into(),
                writer: "w".into(),
                epoch: 1,
                seq: 0,
                event_time_us: 0,
                payload,
            };
            let out = fold.add(&e);
            (out.len(), fold.held)
        };
        let request =
            |call, body| serde_json::json!({"type": "request", "call": call, "body": body});
        let body = |text| serde_json::json!({"type": "body", "call": "z", "text": text});
        assert_eq!(add(request("z", "12345")), (0, 5));
        assert_eq!(add(request("b", "123")), (0, 8), "two calls open, the most");
        assert_eq!(add(body("ab")), (0, 10), "ten bytes held, the most");
        assert_eq!(add(body("c")), (1, 3), "z, the oldest, put out");
    }

    /// Why: an answer that is not streamed is one body, and each provider's has its text in a
    /// place of its own; an end of stream (`[DONE]`) and events with no text add nothing.
    #[test]
    fn an_answer_s_text_is_found_in_each_provider_s_shape() {
        let anthropic = r#"{"content":[{"type":"text","text":"hel"},{"type":"tool_use"},{"type":"text","text":"lo"}]}"#;
        let openai = r#"{"choices":[{"message":{"role":"assistant","content":"hello"}}]}"#;
        let sse = "event: message_start\ndata: {\"type\":\"message_start\"}\n\n\
                   data: {\"delta\":{\"text\":\"hel\"}}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"lo\"}}]}\n\ndata: [DONE]\n\n";
        for body in [anthropic, openai, sse] {
            assert_eq!(answer(body), "hello", "{body}");
        }
        assert_eq!(answer("not json"), "");
        // an answer that is no event stream, in pieces cut anywhere: whole at its end; a piece
        // that is not UTF-8 (`text_base64`) adds no text
        let mut fold = Calls::default();
        let (a, b) = openai.split_at(20);
        let steps = [
            serde_json::json!({"type": "request", "call": "n", "upstream": "openai", "path": "/v1/chat/completions", "body": "{}"}),
            serde_json::json!({"type": "body", "call": "n", "text": a}),
            serde_json::json!({"type": "body", "call": "n", "text_base64": "/w=="}),
            serde_json::json!({"type": "body", "call": "n", "text": b}),
            serde_json::json!({"type": "end", "call": "n", "done": true}),
        ];
        let rows: Vec<String> = (steps.iter())
            .flat_map(|v| {
                fold.add(&Event {
                    stream: "acme/s".into(),
                    writer: "w".into(),
                    epoch: 1,
                    seq: 0,
                    event_time_us: 0,
                    payload: bytes::Bytes::from(v.to_string()),
                })
            })
            .collect();
        let row: serde_json::Value = serde_json::from_str(rows.concat().trim_end()).unwrap();
        assert_eq!((row["answer"].as_str(), rows.len()), (Some("hello"), 1));
        assert_eq!(Format::parse(None), Some(Format::Jsonl));
        assert_eq!(Format::parse(Some("jsonl")), Some(Format::Jsonl));
        assert_eq!(Format::parse(Some("calls")), Some(Format::Calls));
        assert_eq!(Format::parse(Some("parquet")), None);
    }
}
