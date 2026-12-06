//! `POST /v1/traces`: OTLP/HTTP ingest of GenAI traces (the design notes).
//!
//! - **Encodings.** `application/x-protobuf` (`decode_protobuf`, a hand-written decoder of the
//!   few messages a span takes) or `application/json` (`decode_json`: hex ids, integer enums,
//!   64-bit numbers as strings or numbers); either may be `Content-Encoding: gzip`.
//! - **Where a span goes** (`stream_of`): one with `gen_ai.conversation.id` to
//!   `{prefix}/{conversation id}`, the others to `{prefix}/traces/{trace id}`, under the
//!   tenant's first prefix. Each span is one event, its JSON (`span_json`, `SPAN_VERSION`),
//!   with the GenAI attributes of `KEPT` and no others, and its resource's attributes whole
//!   (`service.name` among them; an event of version 1, before them, has none).
//! - **Answers.** 200 `{}`, or `partialSuccess` naming the spans no stream could take; 400
//!   for bad data; a refused append's own answer (429, 503) otherwise, which the exporter
//!   retries.
pub const KEPT: [&str; 9] = [
    "gen_ai.conversation.id",
    "gen_ai.operation.name",
    "gen_ai.provider.name",
    "gen_ai.system",
    "gen_ai.request.model",
    "gen_ai.usage.input_tokens",
    "gen_ai.usage.output_tokens",
    "gen_ai.input.messages",
    "gen_ai.output.messages",
];
/// How deep values nest in arrays and maps: deeper is refused. (A map is 4 levels of
/// OTLP/JSON, whose parser stops at 128: 16 is where both encodings take the same values.)
pub const MAX_DEPTH: usize = 16;

/// Why a request's bytes are not spans.
pub type Bad = &'static str;

/// A span whose ids are not a trace id of 16 bytes and a span id of 8: not taken, and named
/// in `partialSuccess` (the request's other spans are).
pub const BAD_ID: Bad = "a trace id of other than 16 bytes, or a span id of other than 8";
/// Most spans a request holds: past it, 413 (an SDK's batch is 512, a collector's 8,192).
pub const MAX_SPANS: usize = 1 << 14;
pub const TOO_MANY: Bad = "more spans than a request may hold";

/// A request's spans, and how many it held whose ids were bad (`BAD_ID`).
#[derive(Debug, PartialEq)]
pub struct Decoded {
    pub spans: Vec<Span>,
    pub bad_ids: u64,
}

impl Decoded {
    /// Takes one more span, or counts a bad one: refused past `MAX_SPANS`.
    fn add(&mut self, s: Result<Span, Bad>) -> Result<(), Bad> {
        if self.spans.len() + self.bad_ids as usize >= MAX_SPANS {
            return Err(TOO_MANY);
        }
        match s {
            Ok(s) => self.spans.push(s),
            Err(BAD_ID) => self.bad_ids += 1,
            Err(why) => return Err(why),
        }
        Ok(())
    }
}

/// An attribute's value (OTLP's `AnyValue`; `Empty` is one with none set).
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Empty,
    Str(String),
    Bool(bool),
    Int(i64),
    Double(f64),
    Bytes(Vec<u8>),
    Array(Vec<Value>),
    Map(Vec<(String, Value)>),
}

/// What is kept of a span.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Span {
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub parent_span_id: Option<[u8; 8]>,
    pub name: String,
    pub kind: i32,
    pub start_ns: u64,
    pub end_ns: u64,
    pub status_code: i32,
    pub status_message: String,
    /// Those of `KEPT`, in the order sent.
    pub attributes: Vec<(String, Value)>,
    /// Its resource's attributes (`service.name` among them), as sent: one copy for the spans
    /// of its group.
    pub resource: std::sync::Arc<Vec<(String, Value)>>,
}

// ---- protobuf (opentelemetry/proto/collector/trace/v1, trace/v1, common/v1) ----

/// A field's value, by its wire type (groups, 3 and 4, are refused).
enum Wire<'a> {
    Varint(u64),
    I64(u64),
    Len(&'a [u8]),
    I32,
}

fn varint(b: &mut &[u8]) -> Result<u64, Bad> {
    let (mut x, mut shift) = (0u64, 0);
    loop {
        let (&c, rest) = b.split_first().ok_or("a varint cut short")?;
        *b = rest;
        // (the tenth byte holds the 64th bit alone: it ends the varint, or it is too long)
        if shift == 63 && c > 1 {
            return Err("a varint past 64 bits");
        }
        x |= ((c & 0x7f) as u64) << shift;
        if c < 0x80 {
            return Ok(x);
        }
        shift += 7;
    }
}

fn take<'a>(b: &mut &'a [u8], n: usize) -> Result<&'a [u8], Bad> {
    let (head, rest) = b.split_at_checked(n).ok_or("a field cut short")?;
    *b = rest;
    Ok(head)
}

/// Each field of a message, in order: its number and value.
fn fields<'a>(mut b: &'a [u8]) -> impl Iterator<Item = Result<(u64, Wire<'a>), Bad>> {
    std::iter::from_fn(move || {
        if b.is_empty() {
            return None;
        }
        let mut field = || {
            let tag = varint(&mut b)?;
            let number = tag >> 3;
            if number == 0 || number > (1 << 29) - 1 {
                return Err("a field numbered out of range");
            }
            let w = match tag & 7 {
                0 => Wire::Varint(varint(&mut b)?),
                1 => Wire::I64(u64::from_le_bytes(take(&mut b, 8)?.try_into().unwrap())),
                2 => {
                    let n = usize::try_from(varint(&mut b)?).map_err(|_| "a field cut short")?;
                    Wire::Len(take(&mut b, n)?)
                }
                5 => take(&mut b, 4).map(|_| Wire::I32)?,
                _ => return Err("a wire type OTLP does not use"),
            };
            Ok((number, w))
        };
        let f = field();
        if f.is_err() {
            b = &[]; // (nothing after the error)
        }
        Some(f)
    })
}

const WRONG: Bad = "a field of the wrong wire type";

fn len_of(w: Wire<'_>) -> Result<&[u8], Bad> {
    match w {
        Wire::Len(b) => Ok(b),
        _ => Err(WRONG),
    }
}

fn string(w: Wire<'_>) -> Result<String, Bad> {
    String::from_utf8(len_of(w)?.to_vec()).map_err(|_| "a string that is not UTF-8")
}

fn varint_of(w: Wire<'_>) -> Result<u64, Bad> {
    match w {
        Wire::Varint(x) => Ok(x),
        _ => Err(WRONG),
    }
}

fn fixed64(w: Wire<'_>) -> Result<u64, Bad> {
    match w {
        Wire::I64(x) => Ok(x),
        _ => Err(WRONG),
    }
}

fn id<const N: usize>(b: &[u8]) -> Result<[u8; N], Bad> {
    b.try_into().map_err(|_| BAD_ID)
}

/// The spans of an `ExportTraceServiceRequest`.
pub fn decode_protobuf(b: &[u8]) -> Result<Decoded, Bad> {
    let mut out = Decoded {
        spans: vec![],
        bad_ids: 0,
    };
    let mut budget = 0;
    for f in fields(b) {
        if let (1, w) = f? {
            // ResourceSpans: its resource (1: its attributes, 1) and scope spans (2)
            let (from, mut resource, mut bytes) = (out.spans.len(), vec![], 0);
            for f in fields(len_of(w)?) {
                match f? {
                    (1, w) => {
                        let r = len_of(w)?;
                        bytes += r.len();
                        for f in fields(r) {
                            if let (1, w) = f? {
                                resource.push(pb_kv(len_of(w)?, 0)?);
                            }
                        }
                    }
                    (2, w) => {
                        // ScopeSpans: its spans (2)
                        for f in fields(len_of(w)?) {
                            if let (2, w) = f? {
                                out.add(pb_span(len_of(w)?))?;
                            }
                        }
                    }
                    _ => {}
                }
            }
            share(&mut out.spans[from..], resource, bytes, &mut budget)?;
        }
    }
    Ok(out)
}

/// A group's resource (`bytes` of the request) on each of its spans, one copy shared, counted
/// against `MAX_RESOURCES` as it is stored with each.
fn share(
    spans: &mut [Span],
    resource: Vec<(String, Value)>,
    bytes: usize,
    budget: &mut usize,
) -> Result<(), Bad> {
    *budget = budget.saturating_add(bytes.saturating_mul(spans.len()));
    if *budget > MAX_RESOURCES {
        return Err(RESOURCE_TOO_LARGE);
    }
    let resource = std::sync::Arc::new(resource);
    spans.iter_mut().for_each(|s| s.resource = resource.clone());
    Ok(())
}

fn pb_span(b: &[u8]) -> Result<Span, Bad> {
    let (mut trace, mut span, mut parent): (&[u8], &[u8], &[u8]) = (&[], &[], &[]);
    let mut s = Span::default();
    for f in fields(b) {
        match f? {
            (1, w) => trace = len_of(w)?,
            (2, w) => span = len_of(w)?,
            (4, w) => parent = len_of(w)?,
            (5, w) => s.name = string(w)?,
            (6, w) => s.kind = varint_of(w)? as i32,
            (7, w) => s.start_ns = fixed64(w)?,
            (8, w) => s.end_ns = fixed64(w)?,
            (9, w) => {
                let (k, v) = pb_kv(len_of(w)?, 0)?;
                if KEPT.contains(&k.as_str()) {
                    s.attributes.push((k, v));
                }
            }
            (15, w) => {
                for f in fields(len_of(w)?) {
                    match f? {
                        (2, w) => s.status_message = string(w)?,
                        (3, w) => s.status_code = varint_of(w)? as i32,
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    (s.trace_id, s.span_id) = (id(trace)?, id(span)?);
    s.parent_span_id = (!parent.is_empty()).then(|| id(parent)).transpose()?;
    Ok(s)
}

fn pb_kv(b: &[u8], depth: usize) -> Result<(String, Value), Bad> {
    let (mut k, mut v) = (String::new(), Value::Empty);
    for f in fields(b) {
        match f? {
            (1, w) => k = string(w)?,
            (2, w) => v = pb_value(len_of(w)?, depth)?,
            _ => {}
        }
    }
    Ok((k, v))
}

fn pb_value(b: &[u8], depth: usize) -> Result<Value, Bad> {
    if depth > MAX_DEPTH {
        return Err(DEEP);
    }
    let mut v = Value::Empty;
    for f in fields(b) {
        v = match f? {
            (1, w) => Value::Str(string(w)?),
            (2, w) => Value::Bool(varint_of(w)? != 0),
            (3, w) => Value::Int(varint_of(w)? as i64),
            (4, w) => Value::Double(f64::from_bits(fixed64(w)?)),
            (5, w) => {
                let mut a = vec![];
                for f in fields(len_of(w)?) {
                    if let (1, w) = f? {
                        a.push(pb_value(len_of(w)?, depth + 1)?);
                    }
                }
                Value::Array(a)
            }
            (6, w) => {
                let mut m = vec![];
                for f in fields(len_of(w)?) {
                    if let (1, w) = f? {
                        m.push(pb_kv(len_of(w)?, depth + 1)?);
                    }
                }
                Value::Map(m)
            }
            (7, w) => Value::Bytes(len_of(w)?.to_vec()),
            _ => continue,
        };
    }
    Ok(v)
}

const DEEP: Bad = "a value nested too deep";

// ---- JSON (OTLP/JSON: protobuf's JSON, with hex ids and integer enums) ----

type Json = serde_json::Value;

/// `v[key]` as a list: absent or null is none.
fn list<'a>(v: &'a Json, key: &str) -> Result<&'a [Json], Bad> {
    match v.get(key) {
        None | Some(Json::Null) => Ok(&[]),
        Some(Json::Array(a)) => Ok(a),
        Some(_) => Err("a list that is not one"),
    }
}

fn text<'a>(v: &'a Json, key: &str) -> Result<&'a str, Bad> {
    match v.get(key) {
        None | Some(Json::Null) => Ok(""),
        Some(Json::String(s)) => Ok(s),
        Some(_) => Err("a string that is not one"),
    }
}

/// A 64-bit number, as a number or a string.
fn number<T: TryFrom<i64> + TryFrom<u64> + std::str::FromStr>(
    v: &Json,
    key: &str,
) -> Result<Option<T>, Bad> {
    const NOT: Bad = "a number that is not one, or out of range";
    let n = match v.get(key) {
        None | Some(Json::Null) => return Ok(None),
        Some(Json::String(s)) => s.parse().ok(),
        Some(Json::Number(n)) => match (n.as_u64(), n.as_i64()) {
            (Some(u), _) => T::try_from(u).ok(),
            (_, Some(i)) => T::try_from(i).ok(),
            _ => None,
        },
        Some(_) => None,
    };
    n.ok_or(NOT).map(Some)
}

fn hex_id<const N: usize>(v: &Json, key: &str) -> Result<Option<[u8; N]>, Bad> {
    let s = text(v, key)?;
    if s.is_empty() {
        return Ok(None);
    }
    let b = s.as_bytes();
    // (hex digits alone: `from_str_radix` takes a sign, "+f")
    if b.len() != 2 * N || !b.iter().all(u8::is_ascii_hexdigit) {
        return Err(BAD_ID);
    }
    let mut out = [0u8; N];
    for (o, pair) in out.iter_mut().zip(b.chunks(2)) {
        let pair = std::str::from_utf8(pair).expect("hex digits");
        *o = u8::from_str_radix(pair, 16).expect("hex digits");
    }
    Ok(Some(out))
}

/// The spans of an `ExportTraceServiceRequest` in OTLP/JSON.
pub fn decode_json(b: &[u8]) -> Result<Decoded, Bad> {
    let v: Json = serde_json::from_slice(b).map_err(|_| "not JSON")?;
    if !v.is_object() {
        return Err("not an object");
    }
    let mut out = Decoded {
        spans: vec![],
        bad_ids: 0,
    };
    let mut budget = 0;
    for rs in list(&v, "resourceSpans")? {
        let from = out.spans.len();
        for ss in list(rs, "scopeSpans")? {
            for s in list(ss, "spans")? {
                out.add(js_span(s))?;
            }
        }
        let (resource, bytes) = match rs.get("resource").filter(|r| !r.is_null()) {
            Some(r) => (
                (list(r, "attributes")?.iter())
                    .map(|kv| js_kv(kv, 0))
                    .collect::<Result<Vec<_>, _>>()?,
                r.to_string().len(),
            ),
            None => (vec![], 0),
        };
        share(&mut out.spans[from..], resource, bytes, &mut budget)?;
    }
    Ok(out)
}

fn js_span(v: &Json) -> Result<Span, Bad> {
    let missing = || BAD_ID;
    let mut s = Span {
        trace_id: hex_id(v, "traceId")?.ok_or_else(missing)?,
        span_id: hex_id(v, "spanId")?.ok_or_else(missing)?,
        parent_span_id: hex_id(v, "parentSpanId")?,
        name: text(v, "name")?.into(),
        kind: number(v, "kind")?.unwrap_or(0),
        start_ns: number(v, "startTimeUnixNano")?.unwrap_or(0),
        end_ns: number(v, "endTimeUnixNano")?.unwrap_or(0),
        ..Span::default()
    };
    if let Some(st) = v.get("status").filter(|s| !s.is_null()) {
        s.status_code = number(st, "code")?.unwrap_or(0);
        s.status_message = text(st, "message")?.into();
    }
    for kv in list(v, "attributes")? {
        let (k, v) = js_kv(kv, 0)?;
        if KEPT.contains(&k.as_str()) {
            s.attributes.push((k, v));
        }
    }
    Ok(s)
}

fn js_kv(v: &Json, depth: usize) -> Result<(String, Value), Bad> {
    let k = text(v, "key")?.to_string();
    match v.get("value") {
        None | Some(Json::Null) => Ok((k, Value::Empty)),
        Some(x) => Ok((k, js_value(x, depth)?)),
    }
}

fn js_value(v: &Json, depth: usize) -> Result<Value, Bad> {
    if depth > MAX_DEPTH {
        return Err(DEEP);
    }
    let Json::Object(o) = v else {
        return Err("a value that is not an object");
    };
    let some = |k: &str| o.get(k).filter(|x| !x.is_null());
    let x = if let Some(s) = some("stringValue") {
        Value::Str(s.as_str().ok_or("a string that is not one")?.into())
    } else if let Some(b) = some("boolValue") {
        Value::Bool(b.as_bool().ok_or("a bool that is not one")?)
    } else if some("intValue").is_some() {
        Value::Int(number(v, "intValue")?.unwrap_or(0))
    } else if let Some(d) = some("doubleValue") {
        Value::Double(d.as_f64().ok_or("a double that is not one")?)
    } else if let Some(a) = some("arrayValue") {
        let values = list(a, "values")?.iter();
        Value::Array(
            values
                .map(|x| js_value(x, depth + 1))
                .collect::<Result<_, _>>()?,
        )
    } else if let Some(m) = some("kvlistValue") {
        let values = list(m, "values")?.iter();
        Value::Map(
            values
                .map(|x| js_kv(x, depth + 1))
                .collect::<Result<_, _>>()?,
        )
    } else if let Some(b) = some("bytesValue") {
        use base64::Engine;
        let b = b.as_str().ok_or("bytes that are not a string")?;
        let b = base64::engine::general_purpose::STANDARD.decode(b);
        Value::Bytes(b.map_err(|_| "bytes that are not base64")?)
    } else {
        Value::Empty
    };
    Ok(x)
}

// ---- the route ----

/// Most bytes of a request, as sent and inflated: past it, 413 (a collector's default is
/// 20 MiB; an SDK's batch of 512 spans is far below).
pub const MAX_REQUEST: usize = 16 << 20;
pub const TOO_LARGE: Bad = "a request inflated past its bound";
/// The bytes a request's resources may come to on their spans, each stored with every span of
/// its group (review of an earlier change: one large resource on many spans).
pub const MAX_RESOURCES: usize = 4 * MAX_REQUEST;
pub const RESOURCE_TOO_LARGE: Bad = "a resource repeated on its spans past its bound";
/// Spans the door remembers it stored, a tenant (`Spans`): about 24 bytes each.
pub const SEEN: usize = 1 << 16;
/// How long a request's spans are stored for: past it, between two spans, 503 for the rest
/// (each append has its own deadline: `Config::append_deadline_ms`).
pub const STORE_FOR: std::time::Duration = std::time::Duration::from_secs(30);

/// `b` inflated from gzip, `most` bytes at most.
pub fn gunzip(b: &[u8], most: usize) -> Result<Vec<u8>, Bad> {
    use std::io::Read;
    let mut out = vec![];
    // (every member: a body of several, `cat a.gz b.gz`, is one gzip stream to HTTP)
    let mut z = flate2::read::MultiGzDecoder::new(b).take(most as u64 + 1);
    z.read_to_end(&mut out)
        .map_err(|_| "a body that is not gzip")?;
    if out.len() > most {
        return Err(TOO_LARGE);
    }
    Ok(out)
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

pub const NO_STREAM: Bad =
    "a conversation id of other than [A-Za-z0-9._~-], or too long: its span is not stored";

/// The stream a span is stored to, under the tenant's `prefix`: its conversation's (a
/// non-empty string `gen_ai.conversation.id`), else its trace's. A conversation id is the
/// name's last part and nothing else, so none names another stream (`traces/…`), a request
/// on one (`…/events`), a query or a line: `NO_STREAM` otherwise.
pub fn stream_of(prefix: &str, s: &Span) -> Result<String, Bad> {
    let prefix = prefix.trim_end_matches('/');
    let conversation = s.attributes.iter().rev().find_map(|(k, v)| match v {
        Value::Str(c) if k == "gen_ai.conversation.id" && !c.is_empty() => Some(c),
        _ => None,
    });
    let Some(c) = conversation else {
        return Ok(format!("{prefix}/traces/{}", hex(&s.trace_id)));
    };
    let plain = |b: &u8| b.is_ascii_alphanumeric() || b"._~-".contains(b);
    let stream = format!("{prefix}/{c}");
    match c.bytes().all(|b| plain(&b)) {
        true => named(stream).ok_or(NO_STREAM),
        false => Err(NO_STREAM),
    }
}

fn value_json(v: &Value) -> Json {
    use base64::Engine;
    match v {
        Value::Empty => Json::Null,
        Value::Str(s) => s.as_str().into(),
        Value::Bool(b) => (*b).into(),
        Value::Int(i) => (*i).into(),
        Value::Double(d) => (*d).into(),
        Value::Bytes(b) => base64::engine::general_purpose::STANDARD.encode(b).into(),
        Value::Array(a) => a.iter().map(value_json).collect(),
        Value::Map(m) => Json::Object(m.iter().map(|(k, v)| (k.clone(), value_json(v))).collect()),
    }
}

/// The stored span's format (`span_json`): 2 holds `resource`; an event with no `version` is
/// 1, of no resource (`service.name` unknown).
pub const SPAN_VERSION: u64 = 2;

/// The event a span is stored as.
pub fn span_json(s: &Span) -> Json {
    let map = |kv: &[(String, Value)]| -> serde_json::Map<_, _> {
        kv.iter().map(|(k, v)| (k.clone(), value_json(v))).collect()
    };
    let (attributes, resource) = (map(&s.attributes), map(&s.resource));
    serde_json::json!({
        "version": SPAN_VERSION,
        "traceId": hex(&s.trace_id),
        "spanId": hex(&s.span_id),
        "parentSpanId": s.parent_span_id.map_or(String::new(), |p| hex(&p)),
        "name": s.name,
        "kind": s.kind,
        "startTimeUnixNano": s.start_ns.to_string(),
        "endTimeUnixNano": s.end_ns.to_string(),
        "status": { "code": s.status_code, "message": s.status_message },
        "attributes": attributes,
        "resource": resource,
    })
}

/// A 200's body (`ExportTraceServiceResponse`): `rejected` spans not taken, and why.
pub fn answer_body(protobuf: bool, rejected: u64, why: &str) -> Vec<u8> {
    match (protobuf, rejected) {
        (false, 0) => b"{}".to_vec(),
        (true, 0) => vec![],
        (false, _) => serde_json::to_vec(&serde_json::json!({
            "partialSuccess": { "rejectedSpans": rejected.to_string(), "errorMessage": why },
        }))
        .expect("JSON"),
        (true, _) => {
            let mut partial = vec![0x08];
            varint_to(rejected, &mut partial);
            partial.push(0x12);
            varint_to(why.len() as u64, &mut partial);
            partial.extend_from_slice(why.as_bytes());
            let mut out = vec![0x0a];
            varint_to(partial.len() as u64, &mut out);
            out.extend_from_slice(&partial);
            out
        }
    }
}

/// A span's name in `Seen`: its stream, trace id and span id.
pub fn digest(stream: &str, s: &Span) -> u64 {
    let key = [stream.as_bytes(), &[0], &s.trace_id, &s.span_id].concat();
    xxhash_rust::xxh3::xxh3_64(&key)
}

/// The spans this door stored lately, and those it is storing, by `digest`: an exporter's
/// retry stores none of them again. Through this gateway process, and the latest `most`
/// stored.
// Limitation: in memory, per process: a retry through another gateway, or a restarted one,
// stores the span again; a read of the stream's spans by id if exporters retry across them
pub struct Seen {
    most: usize,
    stored: std::collections::HashSet<u64>,
    order: std::collections::VecDeque<u64>,
    storing: std::collections::HashSet<u64>,
}

#[derive(Debug, PartialEq)]
pub enum Begin {
    New,
    Stored,
    Storing,
}

impl Seen {
    pub fn new(most: usize) -> Seen {
        Seen {
            most,
            stored: Default::default(),
            order: Default::default(),
            storing: Default::default(),
        }
    }

    /// Whether `key` is to be stored now: then it is storing until `end`.
    pub fn begin(&mut self, key: u64) -> Begin {
        if self.stored.contains(&key) {
            return Begin::Stored;
        }
        match self.storing.insert(key) {
            true => Begin::New,
            false => Begin::Storing,
        }
    }

    pub fn end(&mut self, key: u64, stored: bool) {
        self.storing.remove(&key);
        if stored && self.stored.insert(key) {
            self.order.push_back(key);
            if self.order.len() > self.most {
                let oldest = self.order.pop_front().expect("one");
                self.stored.remove(&oldest);
            }
        }
    }
}

/// Each tenant's `Seen`, of `most` spans: one tenant's spans push none of another's out.
// Limitation: a window a tenant seen by this process, kept for its life; dropped when idle if
// tenants come and go by the thousand
pub struct Spans {
    most: usize,
    by_tenant: std::collections::HashMap<String, Seen>,
}

impl Spans {
    pub fn new(most: usize) -> Spans {
        Spans {
            most,
            by_tenant: Default::default(),
        }
    }

    pub fn of(&mut self, tenant: &str) -> &mut Seen {
        let most = self.most;
        (self.by_tenant.entry(tenant.into())).or_insert_with(|| Seen::new(most))
    }
}

/// `key` of `tenant` storing until dropped: stored if `ok` was set.
struct Storing<'a> {
    spans: &'a parking_lot::Mutex<Spans>,
    tenant: &'a str,
    key: u64,
    ok: bool,
}

impl Drop for Storing<'_> {
    fn drop(&mut self) {
        self.spans.lock().of(self.tenant).end(self.key, self.ok);
    }
}

use crate::http::{Body, Http, Refusal, Tenant, content_length, named, refusal_body, refuse};
use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::header::{CONTENT_ENCODING, CONTENT_TYPE};
use hyper::{Response, StatusCode};
use std::sync::Arc;

/// `POST /v1/traces` from `tenant`. A refusal is a `google.rpc.Status` for a protobuf request
/// (its code, 1, and message, 2), the door's `{error, code}` for a JSON one.
pub(crate) async fn traces(
    door: &Arc<Http>,
    tenant: Arc<Tenant>,
    req: hyper::Request<hyper::body::Incoming>,
) -> Result<Response<Body>, Refusal> {
    let header = |name| req.headers().get(name).and_then(|v| v.to_str().ok());
    let kind = header(CONTENT_TYPE)
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("");
    let protobuf = match kind.trim() {
        "application/x-protobuf" => true,
        "application/json" => false,
        _ => {
            let why = "Content-Type: application/x-protobuf or application/json";
            return refuse(StatusCode::UNSUPPORTED_MEDIA_TYPE, why);
        }
    };
    match ingest(door, tenant, req, protobuf).await {
        Ok((rejected, why)) => Ok(answer(
            protobuf,
            StatusCode::OK,
            answer_body(protobuf, rejected, &why),
        )),
        Err(r) if !protobuf => Err(r),
        Err(Refusal(status, body)) => {
            let why = body["error"].as_str().unwrap_or("");
            Ok(answer(true, status, status_body(status, why)))
        }
    }
}

fn answer(protobuf: bool, status: StatusCode, body: Vec<u8>) -> Response<Body> {
    let ct = match protobuf {
        true => "application/x-protobuf",
        false => "application/json",
    };
    let mut r = Response::new(http_body_util::Full::new(Bytes::from(body)).boxed());
    *r.status_mut() = status;
    r.headers_mut()
        .insert(CONTENT_TYPE, ct.parse().expect("a header"));
    r
}

fn varint_to(mut x: u64, out: &mut Vec<u8>) {
    while x >= 0x80 {
        out.push(x as u8 | 0x80);
        x >>= 7;
    }
    out.push(x as u8);
}

/// A refusal as a `google.rpc.Status`: its gRPC code (`INVALID_ARGUMENT`, `UNAVAILABLE`, …,
/// as OTLP/HTTP maps them) and its words.
pub fn status_body(status: StatusCode, why: &str) -> Vec<u8> {
    let code = match status.as_u16() {
        400 | 411 | 413 | 415 => 3, // INVALID_ARGUMENT
        401 => 16,                  // UNAUTHENTICATED
        403 => 7,                   // PERMISSION_DENIED
        408 => 4,                   // DEADLINE_EXCEEDED
        429 | 507 => 8,             // RESOURCE_EXHAUSTED
        503 => 14,                  // UNAVAILABLE
        _ => 2,                     // UNKNOWN
    };
    let mut out = vec![0x08];
    varint_to(code, &mut out);
    out.push(0x12);
    varint_to(why.len() as u64, &mut out);
    out.extend_from_slice(why.as_bytes());
    out
}

/// The request's spans stored: how many were not taken, and why.
async fn ingest(
    door: &Arc<Http>,
    tenant: Arc<Tenant>,
    req: hyper::Request<hyper::body::Incoming>,
    protobuf: bool,
) -> Result<(u64, String), Refusal> {
    let header = |name| req.headers().get(name).and_then(|v| v.to_str().ok());
    let gzip = match header(CONTENT_ENCODING).unwrap_or("identity") {
        "identity" => false,
        "gzip" => true,
        _ => {
            let why = "Content-Encoding: gzip or none";
            return refuse(StatusCode::UNSUPPORTED_MEDIA_TYPE, why);
        }
    };
    // a body of no length said is chunked: taken up to the bound, and held as that much
    let chunked = header(hyper::header::TRANSFER_ENCODING).is_some_and(|t| t.contains("chunked"));
    let len = match (content_length(&req), chunked) {
        (Err(_), true) => MAX_REQUEST,
        (len, _) => len?,
    };
    let large = |what: &str| {
        let why = format!("a request {what} past {MAX_REQUEST} bytes");
        refuse(StatusCode::PAYLOAD_TOO_LARGE, why)
    };
    if len > MAX_REQUEST {
        return large("of");
    }
    // a compressed body is held as what it may inflate to, as well: what it says it is
    // counts for nothing of what it holds once inflated. In the body's own admission: taken
    // after it, holding it, two exporters each waited for the other's (`MC_door_room_extra_
    // after`)
    let inflating = if gzip { MAX_REQUEST } else { 0 };
    let (body, room) = door.body(req, len, inflating).await?;
    let bad = |why: Bad| {
        Refusal(
            StatusCode::BAD_REQUEST,
            refusal_body(StatusCode::BAD_REQUEST, why),
        )
    };
    let inflated;
    let body = match gzip {
        false => &body[..],
        true => match gunzip(&body, MAX_REQUEST) {
            Err(TOO_LARGE) => return large("inflated"),
            Err(why) => return Err(bad(why)),
            Ok(b) => {
                inflated = b;
                &inflated[..]
            }
        },
    };
    let decoded = match protobuf {
        true => decode_protobuf(body),
        false => decode_json(body),
    };
    let decoded = match decoded {
        Err(TOO_MANY) => {
            let why = format!("a request of more than {MAX_SPANS} spans");
            return refuse(StatusCode::PAYLOAD_TOO_LARGE, why);
        }
        d => d.map_err(bad)?,
    };
    // (stored apart from the request, holding the request's room until it ends: an exporter
    // that gives up on it mid-way, and closes the connection, does not cut a span's append
    // off with its outcome unknown; its retry finds the span storing, then stored)
    let door = door.clone();
    let stored = tokio::spawn(async move {
        let _room = room;
        store(&door, &tenant, decoded.spans, STORE_FOR).await
    });
    let (mut rejected, mut why) = stored.await.expect("storing spans does not panic")?;
    if decoded.bad_ids > 0 {
        (rejected, why) = (rejected + decoded.bad_ids, BAD_ID.into());
    }
    Ok((rejected, why))
}

/// Each span appended to its stream as `tenant`'s (`Http::append_as`), but those stored
/// already or storing (`Spans`): how many no stream could take, and why. A refused append is
/// the request's answer (429 and 503 are retried): what was stored before it is not again.
/// Past `deadline`, between two spans, the rest is told to come back (503).
// Limitation: a span an append, one after another; appends of a stream's spans in one batch if
// exporters' requests take long
async fn store(
    door: &Http,
    tenant: &Tenant,
    spans: Vec<Span>,
    deadline: std::time::Duration,
) -> Result<(u64, String), Refusal> {
    let started = crate::clock::now();
    let prefix = tenant.cfg.prefixes.first().map_or("", String::as_str);
    let (mut rejected, mut why) = (0, String::new());
    for s in spans {
        if crate::clock::elapsed(started) >= deadline {
            let why = "the request's spans took past their deadline: send it again for the rest";
            return refuse(StatusCode::SERVICE_UNAVAILABLE, why);
        }
        let stream = match stream_of(prefix, &s) {
            Ok(stream) => stream,
            Err(no) => {
                (rejected, why) = (rejected + 1, no.into());
                continue;
            }
        };
        // (before what the door remembers: a token that does not write is told so, whatever
        // was stored)
        if !tenant.cfg.writes(&stream) {
            return refuse(StatusCode::FORBIDDEN, format!("forbidden: {stream}"));
        }
        let key = digest(&stream, &s);
        let begun = door.spans.lock().of(prefix).begin(key);
        let mut storing = match begun {
            Begin::Stored => continue,
            Begin::Storing => {
                let why = "a span of this request is being stored by an earlier try: try again";
                return refuse(StatusCode::SERVICE_UNAVAILABLE, why);
            }
            Begin::New => Storing {
                spans: &door.spans,
                tenant: prefix,
                key,
                ok: false,
            },
        };
        let body = serde_json::to_vec(&span_json(&s)).expect("JSON");
        // (in the request's room: its body's and what it inflates to, `Http::body`)
        door.append_as_held(tenant, &stream, body.into()).await?;
        storing.ok = true;
    }
    Ok((rejected, why))
}

#[cfg(kani)]
mod proofs {
    use super::*;

    // (The whole of `decode_protobuf` is not proved: each nested message, and each value in
    // a value, costs CBMC a copy of every loop below it to the unwind bound, whatever the
    // input's length; 3 bytes ran past 25 minutes and 10 GB. Every byte it reads goes through
    // `varint` and `fields`, proved here; what it makes of them is `props`'.)

    /// `varint` never panics, and reads what a reference reads: the 7-bit groups of the
    /// bytes up to the first under 0x80, at most ten, the tenth holding one bit.
    #[kani::proof]
    #[kani::unwind(12)]
    fn varint_reads_what_a_reference_reads() {
        let b: [u8; 11] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        let mut rest = &b[..n];
        let got = varint(&mut rest);
        let end = b[..n].iter().position(|&c| c < 0x80);
        match end {
            Some(i) if i < 9 || (i == 9 && b[9] <= 1) => {
                let want = (0..=i).fold(0u64, |x, j| x | ((b[j] & 0x7f) as u64) << (7 * j));
                assert!(got == Ok(want) && rest.len() == n - i - 1);
            }
            _ => assert!(got.is_err()),
        }
    }

    /// `fields` never panics, and the values it gives take no more than the message's bytes
    /// between them: a length the network says is never taken past the end.
    #[kani::proof]
    #[kani::unwind(11)]
    fn fields_take_only_bytes_of_the_message() {
        let b: [u8; 8] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        let mut taken = 0;
        for f in fields(&b[..n]) {
            let Ok((number, w)) = f else { break };
            assert!(number >= 1 && number < 1 << 29);
            if let Wire::Len(x) = w {
                taken += x.len();
                assert!(taken < n);
            }
        }
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use base64::Engine;
    use proptest::prelude::*;

    /// The decoders as these tests read them: a span with a bad id is refused (where the
    /// route takes the others and names it in `partialSuccess`).
    fn pb_spans(b: &[u8]) -> Result<Vec<Span>, Bad> {
        let d = decode_protobuf(b)?;
        if d.bad_ids > 0 {
            return Err(BAD_ID);
        }
        Ok(d.spans)
    }

    fn js_spans(b: &[u8]) -> Result<Vec<Span>, Bad> {
        let d = decode_json(b)?;
        if d.bad_ids > 0 {
            return Err(BAD_ID);
        }
        Ok(d.spans)
    }

    // ---- an exporter's encodings, for the tests ----

    fn varint(mut x: u64, out: &mut Vec<u8>) {
        while x >= 0x80 {
            out.push(x as u8 | 0x80);
            x >>= 7;
        }
        out.push(x as u8);
    }

    fn tag(field: u32, wire: u8, out: &mut Vec<u8>) {
        varint(((field as u64) << 3) | wire as u64, out);
    }

    fn len(field: u32, b: &[u8], out: &mut Vec<u8>) {
        tag(field, 2, out);
        varint(b.len() as u64, out);
        out.extend_from_slice(b);
    }

    fn pb_value(v: &Value) -> Vec<u8> {
        let mut o = vec![];
        tag(8, 0, &mut o); // (unknown: skipped)
        varint(1, &mut o);
        match v {
            Value::Empty => {}
            Value::Str(s) => len(1, s.as_bytes(), &mut o),
            Value::Bool(b) => {
                tag(2, 0, &mut o);
                varint(*b as u64, &mut o);
            }
            Value::Int(i) => {
                tag(3, 0, &mut o);
                varint(*i as u64, &mut o);
            }
            Value::Double(d) => {
                tag(4, 1, &mut o);
                o.extend_from_slice(&d.to_le_bytes());
            }
            Value::Array(a) => {
                let mut inner = vec![];
                a.iter().for_each(|v| len(1, &pb_value(v), &mut inner));
                len(5, &inner, &mut o);
            }
            Value::Map(m) => {
                let mut inner = vec![];
                m.iter().for_each(|(k, v)| len(1, &pb_kv(k, v), &mut inner));
                len(6, &inner, &mut o);
            }
            Value::Bytes(b) => len(7, b, &mut o),
        }
        o
    }

    fn pb_kv(k: &str, v: &Value) -> Vec<u8> {
        let mut o = vec![];
        tag(3, 0, &mut o); // (unknown: skipped)
        varint(7, &mut o);
        len(1, k.as_bytes(), &mut o);
        len(2, &pb_value(v), &mut o);
        o
    }

    fn pb_span(s: &Span) -> Vec<u8> {
        let mut o = vec![];
        len(1, &s.trace_id, &mut o);
        len(2, &s.span_id, &mut o);
        len(3, b"tracestate=1", &mut o); // (not kept)
        if let Some(p) = s.parent_span_id {
            len(4, &p, &mut o);
        }
        len(5, s.name.as_bytes(), &mut o);
        tag(6, 0, &mut o);
        varint(s.kind as i64 as u64, &mut o);
        tag(7, 1, &mut o);
        o.extend_from_slice(&s.start_ns.to_le_bytes());
        tag(8, 1, &mut o);
        o.extend_from_slice(&s.end_ns.to_le_bytes());
        for (k, v) in &s.attributes {
            len(9, &pb_kv(k, v), &mut o);
        }
        let mut status = vec![];
        len(1, b"unknown", &mut status);
        len(2, s.status_message.as_bytes(), &mut status);
        tag(3, 0, &mut status);
        varint(s.status_code as i64 as u64, &mut status);
        len(15, &status, &mut o);
        tag(16, 5, &mut o); // flags (not kept)
        o.extend_from_slice(&1u32.to_le_bytes());
        o
    }

    /// The spans in `groups` resource spans of one scope spans each.
    fn protobuf(spans: &[Span], groups: usize) -> Vec<u8> {
        let mut out = vec![];
        for part in spans.chunks(spans.len().div_ceil(groups).max(1)) {
            let mut scope = vec![];
            len(1, b"\x0a\x01s", &mut scope); // (a scope, named)
            part.iter().for_each(|s| len(2, &pb_span(s), &mut scope));
            let mut resource = vec![];
            for (k, v) in part[0].resource.iter() {
                len(1, &pb_kv(k, v), &mut resource);
            }
            let mut rs = vec![];
            len(1, &resource, &mut rs);
            len(2, &scope, &mut rs);
            len(3, b"https://opentelemetry.io/schemas/1.26.0", &mut rs); // (its schema_url: not kept)
            len(1, &rs, &mut out);
        }
        out
    }

    fn hex(b: &[u8]) -> String {
        b.iter().map(|x| format!("{x:02x}")).collect()
    }

    /// A 64-bit number as a string or a number, as an exporter may send it.
    fn n(x: impl ToString + Into<serde_json::Value>, string: bool) -> serde_json::Value {
        match string {
            true => serde_json::Value::String(x.to_string()),
            false => x.into(),
        }
    }

    fn js_value(v: &Value, strings: bool) -> serde_json::Value {
        use serde_json::json;
        match v {
            Value::Empty => json!({}),
            Value::Str(s) => json!({ "stringValue": s }),
            Value::Bool(b) => json!({ "boolValue": b }),
            Value::Int(i) => json!({ "intValue": n(*i, strings) }),
            Value::Double(d) => json!({ "doubleValue": d }),
            Value::Bytes(b) => {
                json!({ "bytesValue": base64::engine::general_purpose::STANDARD.encode(b) })
            }
            Value::Array(a) => {
                let values: Vec<_> = a.iter().map(|v| js_value(v, strings)).collect();
                json!({ "arrayValue": { "values": values } })
            }
            Value::Map(m) => {
                let values: Vec<_> = m.iter().map(|(k, v)| js_kv(k, v, strings)).collect();
                json!({ "kvlistValue": { "values": values } })
            }
        }
    }

    /// (a key-value of no value has none, where an array's empty value is `{}`)
    fn js_kv(k: &str, v: &Value, strings: bool) -> serde_json::Value {
        match v {
            Value::Empty => serde_json::json!({ "key": k }),
            v => serde_json::json!({ "key": k, "value": js_value(v, strings) }),
        }
    }

    fn json(spans: &[Span], strings: bool) -> Vec<u8> {
        let resource: Vec<_> = (spans.first().map(|s| &s.resource[..]).unwrap_or_default())
            .iter()
            .map(|(k, v)| js_kv(k, v, strings))
            .collect();
        let spans: Vec<_> = spans
            .iter()
            .map(|s| {
                let attributes: Vec<_> = s
                    .attributes
                    .iter()
                    .map(|(k, v)| js_kv(k, v, strings))
                    .collect();
                let mut j = serde_json::json!({
                    "traceId": hex(&s.trace_id),
                    "spanId": hex(&s.span_id),
                    "name": s.name,
                    "kind": s.kind,
                    "startTimeUnixNano": n(s.start_ns, strings),
                    "endTimeUnixNano": n(s.end_ns, strings),
                    "attributes": attributes,
                    "status": { "code": s.status_code, "message": s.status_message },
                    "flags": 1,
                });
                if let Some(p) = s.parent_span_id {
                    j["parentSpanId"] = hex(&p).into();
                }
                j
            })
            .collect();
        let req = serde_json::json!({ "resourceSpans": [{
            "resource": { "attributes": resource },
            "scopeSpans": [{ "scope": { "name": "s" }, "spans": spans }],
        }]});
        serde_json::to_vec(&req).unwrap()
    }

    // ---- the spans an exporter sends ----

    fn value() -> impl Strategy<Value = Value> {
        let leaf = prop_oneof![
            Just(Value::Empty),
            ".{0,8}".prop_map(Value::Str),
            any::<bool>().prop_map(Value::Bool),
            any::<i64>().prop_map(Value::Int),
            (-1e9f64..1e9).prop_map(Value::Double),
            proptest::collection::vec(any::<u8>(), 0..8).prop_map(Value::Bytes),
        ];
        leaf.prop_recursive(3, 12, 4, |inner| {
            prop_oneof![
                proptest::collection::vec(inner.clone(), 0..4).prop_map(Value::Array),
                proptest::collection::vec(("[a-z]{1,4}", inner), 0..4).prop_map(Value::Map),
            ]
        })
    }

    fn key() -> impl Strategy<Value = String> {
        prop_oneof![
            proptest::sample::select(&KEPT[..]).prop_map(String::from),
            "[a-z.]{1,12}",
        ]
    }

    fn span() -> impl Strategy<Value = Span> {
        (
            (
                any::<[u8; 16]>(),
                any::<[u8; 8]>(),
                any::<Option<[u8; 8]>>(),
            ),
            (
                ".{0,12}",
                0i32..6,
                any::<u64>(),
                any::<u64>(),
                0i32..3,
                ".{0,8}",
            ),
            proptest::collection::vec((key(), value()), 0..6),
        )
            .prop_map(
                |((t, s, p), (name, kind, a, b, code, msg), attributes)| Span {
                    trace_id: t,
                    span_id: s,
                    parent_span_id: p,
                    name,
                    kind,
                    start_ns: a,
                    end_ns: b,
                    status_code: code,
                    status_message: msg,
                    attributes,
                    resource: Default::default(),
                },
            )
    }

    proptest! {
        /// Why (E3): a span's resource (`service.name`, the host, the deployment) is what an
        /// operator groups traces by; it reaches the stored event whole, in either encoding,
        /// each request's own resource on its spans.
        #[test]
        fn a_span_s_resource_reaches_its_stored_event(
            spans in proptest::collection::vec(span(), 1..4),
            resource in proptest::collection::vec((key(), value()), 0..4),
            strings in any::<bool>(),
        ) {
            let spans: Vec<Span> = spans.into_iter().map(|s| Span { resource: resource.clone().into(), ..s }).collect();
            let want = kept(spans.clone());
            prop_assert_eq!(pb_spans(&protobuf(&spans, 1)), Ok(want.clone()));
            prop_assert_eq!(js_spans(&json(&spans, strings)), Ok(want.clone()));
            let stored = span_json(&want[0]);
            prop_assert_eq!(&stored["version"], &serde_json::json!(SPAN_VERSION));
            let r = stored["resource"].as_object().unwrap();
            for (k, v) in &resource {
                prop_assert!(r.get(k) == Some(&value_json(v)) || resource.iter().filter(|x| &x.0 == k).count() > 1, "{}", k);
            }
        }
    }

    /// Why (review of an earlier change): a resource is stored with every span of its group, so one large
    /// resource on many spans would be many times the request, in memory and in the log: a
    /// request whose resources come to more than `MAX_RESOURCES` on their spans is refused, in
    /// either encoding, and one under it is taken.
    #[test]
    fn a_large_resource_on_many_spans_is_refused() {
        let base = Span {
            trace_id: [1; 16],
            span_id: [2; 8],
            parent_span_id: None,
            name: "s".into(),
            kind: 1,
            start_ns: 1,
            end_ns: 2,
            status_code: 0,
            status_message: String::new(),
            attributes: vec![],
            resource: vec![("big".into(), Value::Str("x".repeat(64 << 10)))].into(),
        };
        for (n, ok) in [(512, true), (2048, false)] {
            let spans = vec![base.clone(); n];
            let pb = pb_spans(&protobuf(&spans, 1)).map(|s| s.len());
            let js = js_spans(&json(&spans, true)).map(|s| s.len());
            let want = if ok { Ok(n) } else { Err(RESOURCE_TOO_LARGE) };
            assert_eq!((pb, js), (want, want), "{n} spans");
        }
        // The bound itself is taken; a byte past it is not.
        for (bytes, ok) in [(MAX_RESOURCES, true), (MAX_RESOURCES + 1, false)] {
            let mut budget = 0;
            let r = share(&mut [base.clone()], vec![], bytes, &mut budget);
            assert_eq!(r.is_ok(), ok, "{bytes} bytes");
        }
    }

    /// What the door keeps of `spans`: the attributes of `KEPT`.
    fn kept(mut spans: Vec<Span>) -> Vec<Span> {
        for s in &mut spans {
            s.attributes.retain(|(k, _)| KEPT.contains(&k.as_str()));
        }
        spans
    }

    proptest! {
        /// Why: an exporter sends either encoding (the Python SDK's protobuf by default, a
        /// browser's JSON); a span must be the same span, the same stored JSON, whichever.
        #[test]
        fn json_and_protobuf_decode_to_the_same_spans(
            spans in proptest::collection::vec(span(), 0..5),
            groups in 1usize..3,
            strings in any::<bool>(),
        ) {
            let want = kept(spans.clone());
            prop_assert_eq!(pb_spans(&protobuf(&spans, groups)), Ok(want.clone()));
            prop_assert_eq!(js_spans(&json(&spans, strings)), Ok(want));
        }

        /// Why: a request cut short (a client that died mid-send, a proxy's limit) must never
        /// store a span that was not sent: it is refused, or (cut between two resource spans,
        /// where protobuf cannot tell) it holds the spans before the cut and no other.
        #[test]
        fn a_cut_request_is_refused_or_holds_only_whole_spans_that_were_sent(
            spans in proptest::collection::vec(span(), 1..4),
            groups in 1usize..3,
            cut in any::<proptest::sample::Index>(),
        ) {
            let want = kept(spans.clone());
            let pb = protobuf(&spans, groups);
            let at = cut.index(pb.len());
            if let Ok(got) = pb_spans(&pb[..at]) {
                prop_assert!(want.starts_with(&got), "{got:?}");
                prop_assert!(got.len() < want.len());
            }
            let js = json(&spans, false);
            prop_assert!(js_spans(&js[..cut.index(js.len())]).is_err());
        }

        /// Why: the bytes are the network's: no input panics either decoder.
        #[test]
        fn any_bytes_are_spans_or_refused(b in proptest::collection::vec(any::<u8>(), 0..64)) {
            let _ = pb_spans(&b);
            let _ = js_spans(&b);
        }

        /// Why: a byte changed in transit is caught where the format can catch it, and never
        /// panics where it cannot (a string's byte is still a string).
        #[test]
        fn a_damaged_request_never_panics(
            spans in proptest::collection::vec(span(), 1..3),
            at in any::<proptest::sample::Index>(),
            x in 1u8..,
        ) {
            let mut pb = protobuf(&spans, 1);
            let i = at.index(pb.len());
            pb[i] ^= x;
            let _ = pb_spans(&pb);
        }
    }

    /// Why: a value nested past `MAX_DEPTH` would recurse on the network's say-so: refused,
    /// in either encoding.
    #[test]
    fn a_value_nested_too_deep_is_refused() {
        // in maps
        let mut map = Value::Int(1);
        for _ in 0..MAX_DEPTH + 1 {
            map = Value::Map(vec![("k".into(), map)]);
        }
        let s = |v| Span {
            trace_id: [1; 16],
            span_id: [2; 8],
            attributes: vec![("gen_ai.input.messages".into(), v)],
            ..Span::default()
        };
        assert!(pb_spans(&protobuf(&[s(map.clone())], 1)).is_err());
        assert!(js_spans(&json(&[s(map.clone())], false)).is_err());
        let Value::Map(m) = map else { unreachable!() };
        let fits = s(m[0].1.clone());
        assert_eq!(
            pb_spans(&protobuf(std::slice::from_ref(&fits), 1)),
            Ok(vec![fits.clone()])
        );
        assert_eq!(
            js_spans(&json(std::slice::from_ref(&fits), false)),
            Ok(vec![fits])
        );
        // in arrays
        let mut deep = Value::Int(1);
        for _ in 0..MAX_DEPTH + 1 {
            deep = Value::Array(vec![deep]);
        }
        let mut s = Span {
            trace_id: [1; 16],
            span_id: [2; 8],
            parent_span_id: None,
            name: "chat".into(),
            kind: 3,
            start_ns: 1,
            end_ns: 2,
            status_code: 0,
            status_message: String::new(),
            attributes: vec![("gen_ai.input.messages".into(), deep)],
            resource: Default::default(),
        };
        assert!(pb_spans(&protobuf(&[s.clone()], 1)).is_err());
        assert!(js_spans(&json(&[s.clone()], false)).is_err());
        let Value::Array(a) = s.attributes[0].1.clone() else {
            unreachable!()
        };
        s.attributes[0].1 = a[0].clone();
        assert!(pb_spans(&protobuf(&[s.clone()], 1)).is_ok());
        assert!(js_spans(&json(&[s], false)).is_ok());
    }

    /// Why: ids are what a span is found by and deduplicated on: a trace id of other than 16
    /// bytes, a span id of other than 8, an id that is not hex, is no span; it is named among
    /// those not taken, and the request's other spans are (an exporter never sends a 400
    /// again: the batch would be lost for one span).
    #[test]
    fn a_span_whose_ids_are_not_their_length_is_not_taken_and_the_others_are() {
        let good = |o: &mut Vec<u8>| {
            len(1, &[1; 16], o);
            len(2, &[2; 8], o);
        };
        let (mut bad, mut ok) = (vec![], vec![]);
        len(1, &[1; 15], &mut bad);
        len(2, &[2; 8], &mut bad);
        good(&mut ok);
        let (mut scope, mut rs, mut req) = (vec![], vec![], vec![]);
        len(2, &bad, &mut scope);
        len(2, &ok, &mut scope);
        len(2, &scope, &mut rs);
        len(1, &rs, &mut req);
        let d = decode_protobuf(&req).unwrap();
        assert_eq!((d.spans.len(), d.bad_ids), (1, 1));
        let j = |t: &str, s: &str| {
            let r = serde_json::json!({ "resourceSpans": [{ "scopeSpans": [{ "spans": [
                { "traceId": t, "spanId": s },
                { "traceId": "ab".repeat(16), "spanId": "cd".repeat(8) },
            ]}]}]});
            let d = decode_json(&serde_json::to_vec(&r).unwrap()).unwrap();
            (d.spans.len(), d.bad_ids)
        };
        assert_eq!(j(&"ab".repeat(16), &"cd".repeat(8)), (2, 0));
        assert_eq!(j(&"ab".repeat(15), &"cd".repeat(8)), (1, 1));
        assert_eq!(j(&"ab".repeat(16), &"cd".repeat(9)), (1, 1));
        assert_eq!(j(&"zz".repeat(16), &"cd".repeat(8)), (1, 1), "not hex");
        assert_eq!(
            j(&format!("+f{}", "ab".repeat(15)), &"cd".repeat(8)),
            (1, 1),
            "a sign"
        );
        assert_eq!(j("", &"cd".repeat(8)), (1, 1), "none");
        // (base64, as protobuf's own JSON writes bytes, is not OTLP's)
        let b64 = base64::engine::general_purpose::STANDARD.encode([1u8; 16]);
        assert_eq!(j(&b64, &"cd".repeat(8)), (1, 1));
    }

    /// Why: a request's spans are held while they are stored, one append each: past
    /// `MAX_SPANS` a request of small spans would hold more than its bytes say, for long.
    #[test]
    fn a_request_of_more_spans_than_its_bound_is_refused() {
        let req = |n: usize| {
            let mut scope = vec![];
            for _ in 0..n {
                let mut o = vec![];
                len(1, &[1; 16], &mut o);
                len(2, &[2; 8], &mut o);
                len(2, &o, &mut scope);
            }
            let (mut rs, mut req) = (vec![], vec![]);
            len(2, &scope, &mut rs);
            len(1, &rs, &mut req);
            req
        };
        assert_eq!(
            decode_protobuf(&req(MAX_SPANS)).unwrap().spans.len(),
            MAX_SPANS
        );
        assert_eq!(decode_protobuf(&req(MAX_SPANS + 1)), Err(TOO_MANY));
        let span = serde_json::json!({ "traceId": "ab".repeat(16), "spanId": "cd".repeat(8) });
        let req = |n: usize| {
            let r = serde_json::json!({ "resourceSpans": [{ "scopeSpans": [{ "spans": vec![span.clone(); n] }]}]});
            serde_json::to_vec(&r).unwrap()
        };
        assert_eq!(decode_json(&req(MAX_SPANS)).unwrap().spans.len(), MAX_SPANS);
        assert_eq!(decode_json(&req(MAX_SPANS + 1)), Err(TOO_MANY));
    }

    /// Why: a field of a known number in the wrong wire type is a sender that is not
    /// speaking OTLP: refused, where an unknown field is skipped whatever its type.
    #[test]
    fn a_known_field_of_the_wrong_type_is_refused_and_an_unknown_one_skipped() {
        let mut req = vec![];
        tag(1, 0, &mut req); // resource_spans as a varint
        varint(5, &mut req);
        assert!(pb_spans(&req).is_err());
        let mut req = vec![];
        tag(9, 0, &mut req);
        varint(5, &mut req);
        tag(10, 5, &mut req);
        req.extend_from_slice(&[0; 4]);
        len(11, b"x", &mut req);
        tag(12, 1, &mut req);
        req.extend_from_slice(&[0; 8]);
        assert_eq!(pb_spans(&req), Ok(vec![]));
        for wire in [3, 4, 6, 7] {
            let mut req = vec![];
            tag(9, wire, &mut req);
            assert!(pb_spans(&req).is_err(), "wire type {wire}");
        }
        // a span whose kind is bytes
        let mut o = vec![];
        len(1, &[1; 16], &mut o);
        len(2, &[2; 8], &mut o);
        len(6, b"x", &mut o);
        let (mut scope, mut rs, mut req) = (vec![], vec![], vec![]);
        len(2, &o, &mut scope);
        len(2, &scope, &mut rs);
        len(1, &rs, &mut req);
        assert_eq!(pb_spans(&req), Err(WRONG));
        // and one whose start time is a varint
        let mut o = vec![];
        len(1, &[1; 16], &mut o);
        len(2, &[2; 8], &mut o);
        tag(7, 0, &mut o);
        varint(5, &mut o);
        let (mut scope, mut rs, mut req) = (vec![], vec![], vec![]);
        len(2, &o, &mut scope);
        len(2, &scope, &mut rs);
        len(1, &rs, &mut req);
        assert_eq!(pb_spans(&req), Err(WRONG));
        // field numbers stop at 2^29 - 1
        let mut req = vec![];
        tag((1 << 29) - 1, 0, &mut req);
        varint(5, &mut req);
        assert_eq!(pb_spans(&req), Ok(vec![]));
        let mut req = vec![];
        varint((1 << 29) << 3, &mut req);
        varint(5, &mut req);
        assert!(pb_spans(&req).is_err(), "field 2^29");
        let req = [0x00, 0x00]; // field 0
        assert!(pb_spans(&req).is_err());
        let req = [
            0x08, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02,
        ];
        assert!(pb_spans(&req).is_err(), "a varint past 64 bits");
        assert!(js_spans(b"[]").is_err(), "not an object");
        let span = |extra: serde_json::Value| {
            let mut s = serde_json::json!({ "traceId": "ab".repeat(16), "spanId": "cd".repeat(8) });
            s.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            let r = serde_json::json!({ "resourceSpans": [{ "scopeSpans": [{ "spans": [s] }] }] });
            js_spans(&serde_json::to_vec(&r).unwrap())
        };
        assert!(span(serde_json::json!({})).is_ok());
        let attribute =
            |v| serde_json::json!({ "attributes": [{ "key": "gen_ai.system", "value": v }] });
        for (why, extra) in [
            ("a name that is no string", serde_json::json!({ "name": 5 })),
            ("a kind of a fraction", serde_json::json!({ "kind": 1.5 })),
            (
                "a kind that is no number",
                serde_json::json!({ "kind": true }),
            ),
            (
                "a time past 64 bits",
                serde_json::json!({ "endTimeUnixNano": "18446744073709551616" }),
            ),
            ("a value that is no object", attribute(serde_json::json!(5))),
            (
                "an int that is no number",
                attribute(serde_json::json!({ "intValue": "x" })),
            ),
        ] {
            assert!(span(extra).is_err(), "{why}");
        }
        assert!(js_spans(br#"{"resourceSpans": {}}"#).is_err(), "not a list");
        assert_eq!(js_spans(b"{}"), Ok(vec![]));
    }
}

#[cfg(test)]
mod props_route {
    use super::*;
    use proptest::prelude::*;
    use std::io::Write;

    fn span(attributes: Vec<(String, Value)>) -> Span {
        Span {
            trace_id: [0xab; 16],
            span_id: [0xcd; 8],
            parent_span_id: Some([0xef; 8]),
            name: "chat gpt-5".into(),
            kind: 3,
            start_ns: u64::MAX,
            end_ns: 2,
            status_code: 2,
            status_message: "boom".into(),
            attributes,
            resource: Default::default(),
        }
    }

    fn conversation(v: Value) -> Vec<(String, Value)> {
        vec![("gen_ai.conversation.id".into(), v)]
    }

    /// Why: a conversation's spans are found in its stream, and a span of no conversation in
    /// its trace's, under the tenant's own prefix (said with its `/` or without).
    #[test]
    fn a_span_goes_to_its_conversation_s_stream_or_its_trace_s() {
        let c = |v| stream_of("acme/", &span(conversation(v))).unwrap();
        assert_eq!(c(Value::Str("c-1".into())), "acme/c-1");
        assert_eq!(c(Value::Str("A.z_~-9".into())), "acme/A.z_~-9");
        assert_eq!(
            stream_of("acme", &span(conversation(Value::Str("c-1".into())))),
            Ok("acme/c-1".into())
        );
        let trace = format!("acme/traces/{}", "ab".repeat(16));
        assert_eq!(stream_of("acme/", &span(vec![])), Ok(trace.clone()));
        // a conversation id is a name's last part, and nothing else: one that would name
        // another stream (`traces/…`), a request on it (`c/events`), a query, a line or no
        // name at all is not taken
        for id in [
            "traces/ab",
            "c/events",
            "a?b",
            "a\r\nb",
            "a b",
            "é",
            "",
            "x".repeat(300).as_str(),
        ] {
            let got = stream_of("acme/", &span(conversation(Value::Str(id.into()))));
            match id {
                "" => assert_eq!(got, Ok(trace.clone())),
                _ => assert_eq!(got, Err(NO_STREAM), "{id:?}"),
            }
        }
        // (an id that is no string, or an empty one, is no conversation)
        assert_eq!(c(Value::Int(7)), trace);
        assert_eq!(c(Value::Str(String::new())), trace);
    }

    /// Why: the stored span is what a reader of the conversation gets: its ids as hex, its
    /// 64-bit times as strings (as OTLP/JSON writes them, exact in any language), its status
    /// and the GenAI attributes as plain JSON values.
    #[test]
    fn a_span_is_stored_as_json_with_its_genai_attributes() {
        let attributes = vec![
            ("gen_ai.request.model".into(), Value::Str("gpt-5".into())),
            ("gen_ai.usage.input_tokens".into(), Value::Int(12)),
            (
                "gen_ai.input.messages".into(),
                Value::Array(vec![Value::Map(vec![
                    ("role".into(), Value::Str("user".into())),
                    ("raw".into(), Value::Bytes(vec![1, 2])),
                    ("t".into(), Value::Double(0.5)),
                    ("ok".into(), Value::Bool(true)),
                    ("none".into(), Value::Empty),
                ])]),
            ),
        ];
        let want = serde_json::json!({
            "version": 2, "resource": {},
            "traceId": "ab".repeat(16), "spanId": "cd".repeat(8), "parentSpanId": "ef".repeat(8),
            "name": "chat gpt-5", "kind": 3,
            "startTimeUnixNano": u64::MAX.to_string(), "endTimeUnixNano": "2",
            "status": { "code": 2, "message": "boom" },
            "attributes": {
                "gen_ai.request.model": "gpt-5",
                "gen_ai.usage.input_tokens": 12,
                "gen_ai.input.messages": [
                    { "role": "user", "raw": "AQI=", "t": 0.5, "ok": true, "none": null }
                ],
            },
        });
        assert_eq!(span_json(&span(attributes)), want);
        let mut root = span(vec![]);
        root.parent_span_id = None;
        assert_eq!(span_json(&root)["parentSpanId"], "");
    }

    /// Why: the exporter reads the answer in its request's encoding: `{}` or nothing when
    /// every span was taken, else `partialSuccess` with how many were not and why
    /// (`ExportTracePartialSuccess`: rejected_spans 1, error_message 2).
    #[test]
    fn the_answer_says_in_the_request_s_encoding_how_many_spans_were_not_taken() {
        assert_eq!(answer_body(false, 0, ""), b"{}");
        assert_eq!(answer_body(true, 0, ""), b"");
        let j: serde_json::Value = serde_json::from_slice(&answer_body(false, 3, "why")).unwrap();
        assert_eq!(
            j,
            serde_json::json!({ "partialSuccess": { "rejectedSpans": "3", "errorMessage": "why" } })
        );
        assert_eq!(
            answer_body(true, 3, "why"),
            [0x0a, 7, 0x08, 3, 0x12, 3, b'w', b'h', b'y']
        );
        let long = "x".repeat(200);
        let pb = answer_body(true, 300, &long);
        assert_eq!(&pb[..7], [0x0a, 206, 1, 0x08, 0xac, 2, 0x12]);
    }

    fn gzip(b: &[u8]) -> Vec<u8> {
        let mut e = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
        e.write_all(b).unwrap();
        e.finish().unwrap()
    }

    /// Why: the bound is what may be held: a body of exactly it is taken.
    #[test]
    fn gzip_of_exactly_its_bound_is_taken() {
        let b = vec![7u8; 100];
        assert_eq!(gunzip(&gzip(&b), 100), Ok(b.clone()));
        assert_eq!(gunzip(&gzip(&b), 99), Err(TOO_LARGE));
        // every member of a body of several (`cat a.gz b.gz`), each bound by the whole
        let two = [gzip(b"ab"), gzip(b"cd")].concat();
        assert_eq!(gunzip(&two, 4), Ok(b"abcd".to_vec()));
        assert_eq!(gunzip(&two, 3), Err(TOO_LARGE));
    }

    /// Why: an exporter tells a refusal it retries from one it drops by its gRPC code
    /// (OTLP/HTTP's mapping): each status the door answers has its code.
    #[test]
    fn a_refusal_s_status_has_its_grpc_code() {
        for (status, code) in [
            (400, 3),
            (411, 3),
            (413, 3),
            (415, 3),
            (401, 16),
            (403, 7),
            (408, 4),
            (429, 8),
            (507, 8),
            (503, 14),
            (500, 2),
        ] {
            let b = status_body(StatusCode::from_u16(status).unwrap(), "why");
            assert_eq!(b, [&[0x08, code, 0x12, 3][..], b"why"].concat(), "{status}");
        }
    }

    /// Why: one tenant's spans must not push another's out of the door's memory: a tenant
    /// that sends many new spans would make every other tenant's retries store twice.
    #[test]
    fn a_tenant_s_spans_do_not_push_another_s_out_of_the_door_s_memory() {
        let mut spans = Spans::new(2);
        let a = spans.of("acme/").begin(1);
        assert_eq!(a, Begin::New);
        spans.of("acme/").end(1, true);
        for k in 10..20 {
            assert_eq!(spans.of("bolt/").begin(k), Begin::New);
            spans.of("bolt/").end(k, true);
        }
        assert_eq!(spans.of("acme/").begin(1), Begin::Stored);
        assert_eq!(spans.of("bolt/").begin(10), Begin::New, "its own window: 2");
    }

    proptest! {
        /// Why: an exporter that compresses sends the same spans; a body that is not gzip is
        /// bad data, and one that inflates past `most` is refused before it is all held.
        #[test]
        fn gzip_comes_back_as_it_was_sent_up_to_its_bound(
            b in proptest::collection::vec(any::<u8>(), 0..2000),
            most in 0usize..2500,
        ) {
            let z = gzip(&b);
            match gunzip(&z, most) {
                Ok(got) => prop_assert!(got == b && b.len() <= most),
                Err(e) => prop_assert!(b.len() > most && e == TOO_LARGE, "{e}"),
            }
            prop_assert!(gunzip(&b, 4000).is_err() || b.starts_with(&[0x1f, 0x8b]));
        }

        /// Why: the door remembers the spans it stored so that a retry stores none twice, and
        /// a span being stored is not stored again beside it; it forgets the oldest past its
        /// bound, and never one it did not store. Against a list of every span stored.
        #[test]
        fn the_door_s_memory_of_spans_is_a_window_of_those_it_stored(
            steps in proptest::collection::vec((0u64..6, any::<bool>()), 0..60),
            most in 1usize..5,
        ) {
            let mut seen = Seen::new(most);
            let mut stored: Vec<u64> = vec![];
            for (key, ok) in steps {
                let recent = stored.iter().rev().take(most).any(|&k| k == key);
                match seen.begin(key) {
                    Begin::Stored => prop_assert!(recent),
                    Begin::Storing => prop_assert!(false, "nothing is being stored"),
                    Begin::New => {
                        prop_assert!(!recent);
                        prop_assert_eq!(seen.begin(key), Begin::Storing);
                        seen.end(key, ok);
                        if ok {
                            stored.push(key);
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod model {
    use super::*;
    use crate::http::Http;
    use crate::http::model::{door_to, one_node};
    use icecore_node::node::LocalNode as Node;
    use std::io::Write;
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    /// One request: its status and body. `len` is the Content-Length said (the body's own if
    /// None).
    async fn ask(at: SocketAddr, head: &str, body: &[u8], len: Option<usize>) -> (u16, Vec<u8>) {
        let mut s = TcpStream::connect(at).await.unwrap();
        let head = format!(
            "{head}\r\nconnection: close\r\ncontent-length: {}\r\n\r\n",
            len.unwrap_or(body.len())
        );
        s.write_all(&[head.as_bytes(), body].concat())
            .await
            .unwrap();
        let mut got = vec![];
        s.read_to_end(&mut got).await.unwrap();
        let end = got.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        let status = String::from_utf8_lossy(&got[9..12]).parse().unwrap();
        (status, got[end + 4..].to_vec())
    }

    /// The status of a request sent as `bytes`, its writing side closed after them if `close`.
    async fn raw(at: SocketAddr, bytes: &[u8], close: bool) -> u16 {
        let mut s = TcpStream::connect(at).await.unwrap();
        s.write_all(bytes).await.unwrap();
        if close {
            s.shutdown().await.unwrap();
        }
        let mut got = vec![];
        s.read_to_end(&mut got).await.unwrap();
        String::from_utf8_lossy(&got[9..12]).parse().unwrap()
    }

    async fn post(at: SocketAddr, token: &str, more: &str, body: &[u8]) -> (u16, Vec<u8>) {
        let head = format!("POST /v1/traces HTTP/1.1\r\nauthorization: Bearer {token}{more}");
        ask(at, &head, body, None).await
    }

    const PB: &str = "\r\ncontent-type: application/x-protobuf";
    const JS: &str = "\r\ncontent-type: application/json";

    /// The events of `stream`, as the read route gives them.
    async fn events(at: SocketAddr, stream: &str) -> Vec<serde_json::Value> {
        let head =
            format!("GET /v1/streams/{stream}/events HTTP/1.1\r\nauthorization: Bearer acme");
        let (status, body) = ask(at, &head, b"", None).await;
        assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
        let page: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let events = page["events"].as_array().unwrap().iter();
        events
            .map(|e| serde_json::from_str(e["text"].as_str().unwrap()).unwrap())
            .collect()
    }

    fn span(trace: u8, id: u8, conversation: Option<&str>) -> Span {
        let mut attributes = vec![("gen_ai.request.model".into(), Value::Str("gpt-5".into()))];
        if let Some(c) = conversation {
            attributes.push(("gen_ai.conversation.id".into(), Value::Str(c.into())));
        }
        Span {
            trace_id: [trace; 16],
            span_id: [id; 8],
            name: "chat".into(),
            kind: 3,
            attributes,
            ..Span::default()
        }
    }

    /// `spans` as an exporter's protobuf (the encoding `answer_body`'s test pins).
    fn protobuf(spans: &[Span]) -> Vec<u8> {
        fn len(field: u8, b: &[u8], out: &mut Vec<u8>) {
            out.push(field << 3 | 2);
            let mut n = b.len();
            while n >= 0x80 {
                out.push(n as u8 | 0x80);
                n >>= 7;
            }
            out.push(n as u8);
            out.extend_from_slice(b);
        }
        let mut scope = vec![];
        for s in spans {
            let mut o = vec![];
            len(1, &s.trace_id, &mut o);
            len(2, &s.span_id, &mut o);
            len(5, s.name.as_bytes(), &mut o);
            for (k, v) in &s.attributes {
                let Value::Str(v) = v else { unreachable!() };
                let (mut kv, mut any) = (vec![], vec![]);
                len(1, v.as_bytes(), &mut any);
                len(1, k.as_bytes(), &mut kv);
                len(2, &any, &mut kv);
                len(9, &kv, &mut o);
            }
            o.extend_from_slice(&[6 << 3, s.kind as u8]);
            len(2, &o, &mut scope);
        }
        let (mut rs, mut req) = (vec![], vec![]);
        len(2, &scope, &mut rs);
        len(1, &rs, &mut req);
        req
    }

    fn gzip(b: &[u8]) -> Vec<u8> {
        let mut e = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
        e.write_all(b).unwrap();
        e.finish().unwrap()
    }

    /// Why: an exporter's spans fill their conversation's stream (and a span of none, its
    /// trace's), each stored once however often the exporter sends it: after an answer it
    /// lost, after a refusal it was told to retry, and while its first try is still storing.
    /// Bad data is refused and not retried; a span no stream can take is named in
    /// `partialSuccess` and the others are stored. Against one node over loopback.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_exporter_s_spans_fill_their_streams_once_however_often_they_are_sent() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (door, at): (Arc<Http>, _) =
            door_to(node_at, |h| h.body_timeout = Duration::from_millis(200)).await;
        let (a, b, c) = (
            span(1, 1, Some("c-1")),
            span(1, 2, Some("c-1")),
            span(2, 3, None),
        );
        let req = protobuf(&[a.clone(), b.clone(), c.clone()]);
        let trace = format!("acme/traces/{}", "02".repeat(16));
        let stored = [span_json(&a), span_json(&b)];
        for _ in 0..2 {
            // (the second: an exporter whose answer was lost)
            assert_eq!(post(at, "acme", PB, &req).await, (200, vec![]));
            assert_eq!(events(at, "acme/c-1").await, stored);
            assert_eq!(events(at, &trace).await, [span_json(&c)]);
        }
        // in JSON, compressed: `{}`
        let d = span(1, 4, Some("c-1"));
        let js = serde_json::json!({ "resourceSpans": [{ "scopeSpans": [{ "spans": [{
            "traceId": "01".repeat(16), "spanId": "04".repeat(8), "name": "chat", "kind": 3,
            "attributes": [
                { "key": "gen_ai.request.model", "value": { "stringValue": "gpt-5" } },
                { "key": "gen_ai.conversation.id", "value": { "stringValue": "c-1" } },
            ],
        }]}]}]});
        let js = gzip(&serde_json::to_vec(&js).unwrap());
        let gz = format!("{JS}; charset=utf-8\r\ncontent-encoding: gzip");
        assert_eq!(post(at, "acme", &gz, &js).await, (200, b"{}".to_vec()));
        assert_eq!(events(at, "acme/c-1").await[2], span_json(&d));
        // a refusal to retry (no room among the requests in flight), and the retry
        let e = span(1, 5, Some("c-1"));
        let full = door.admitted.admit(usize::MAX).await;
        let (status, _) = post(at, "acme", PB, &protobuf(std::slice::from_ref(&e))).await;
        assert_eq!(status, 503);
        drop(full);
        // a retry while its first try is storing: told to come back, and the span is stored
        // by that first try alone
        let key = digest("acme/c-1", &e);
        assert_eq!(door.spans.lock().of("acme/").begin(key), Begin::New);
        let (status, _) = post(at, "acme", PB, &protobuf(std::slice::from_ref(&e))).await;
        assert_eq!(status, 503);
        door.spans.lock().of("acme/").end(key, false);
        let sent = protobuf(std::slice::from_ref(&e));
        assert_eq!(post(at, "acme", PB, &sent).await, (200, vec![]));
        assert_eq!(events(at, "acme/c-1").await.len(), 4);
        // a span no stream can take, beside one that is stored
        let bad = span(3, 6, Some("c\0nul"));
        let f = span(3, 7, Some("c-2"));
        let (status, body) = post(at, "acme", PB, &protobuf(&[bad.clone(), f.clone()])).await;
        assert_eq!(
            (status, &body[..5]),
            (200, &[0x0a, body.len() as u8 - 2, 0x08, 1, 0x12][..])
        );
        assert_eq!(events(at, "acme/c-2").await, [span_json(&f)]);
        // bad data, an encoding the door does not speak, a token that does not write, a
        // body past the bound (said, or inflated to)
        let zeros = gzip(&vec![0; MAX_REQUEST + 1]);
        let refused = [
            (post(at, "acme", PB, b"\x0a\x05ab").await, 400),
            (post(at, "acme", JS, b"{").await, 400),
            (
                post(
                    at,
                    "acme",
                    &format!("{PB}\r\ncontent-encoding: gzip"),
                    b"no",
                )
                .await,
                400,
            ),
            (
                post(at, "acme", "\r\ncontent-type: text/plain", b"{}").await,
                415,
            ),
            (
                post(at, "acme", &format!("{JS}\r\ncontent-encoding: br"), b"{}").await,
                415,
            ),
            (post(at, "acme-reads", PB, &sent).await, 403),
            (
                post(
                    at,
                    "acme",
                    &format!("{PB}\r\ncontent-encoding: gzip"),
                    &zeros,
                )
                .await,
                413,
            ),
        ];
        for (i, ((status, body), want)) in refused.into_iter().enumerate() {
            assert_eq!(status, want, "{i}: {}", String::from_utf8_lossy(&body));
        }
        let head = format!("POST /v1/traces HTTP/1.1\r\nauthorization: Bearer acme{PB}");
        assert_eq!(ask(at, &head, b"", Some(MAX_REQUEST + 1)).await.0, 413);
        // (exactly the bound is taken: then waited for, as it does not come)
        assert_eq!(ask(at, &head, b"", Some(MAX_REQUEST)).await.0, 408);
        // no length said, a body shorter than said, one that does not come
        let head = format!("{head}\r\nconnection: close\r\n");
        assert_eq!(raw(at, format!("{head}\r\n").as_bytes(), false).await, 411);
        let short = format!("{head}content-length: 100\r\n\r\nshort");
        assert_eq!(raw(at, short.as_bytes(), true).await, 400);
        assert_eq!(raw(at, short.as_bytes(), false).await, 408);
        // a protobuf request's refusal is a `google.rpc.Status` (code 1, message 2)
        let (status, body) = post(at, "acme", PB, b"\x0a\x05ab").await;
        assert_eq!((status, &body[..3]), (400, &[0x08, 3, 0x12][..]));
        let (status, body) = post(at, "acme", JS, b"{").await;
        let j: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            (status, &j["code"]),
            (400, &serde_json::json!("bad_request"))
        );
        // a chunked body, as an exporter that streams it sends
        let g = span(4, 8, Some("c-3"));
        let pb = protobuf(std::slice::from_ref(&g));
        let chunked = format!(
            "POST /v1/traces HTTP/1.1\r\nauthorization: Bearer acme{PB}\r\nconnection: close\r\n\
             transfer-encoding: chunked\r\n\r\n{:x}\r\n",
            pb.len()
        );
        let chunked = [chunked.as_bytes(), &pb, b"\r\n0\r\n\r\n"].concat();
        assert_eq!(raw(at, &chunked, false).await, 200);
        assert_eq!(events(at, "acme/c-3").await, [span_json(&g)]);
        // a conversation id that is no name's last part: not taken, the others are
        let (h, i) = (span(5, 9, Some("c-4/events")), span(5, 10, Some("c-4")));
        let (status, body) = post(at, "acme", PB, &protobuf(&[h, i.clone()])).await;
        assert_eq!((status, &body[2..4]), (200, &[0x08, 1][..]));
        assert!(body.ends_with(NO_STREAM.as_bytes()), "it says why");
        assert_eq!(events(at, "acme/c-4").await, [span_json(&i)]);
        assert_eq!(events(at, "acme/c-1").await.len(), 4);
        drop(node);
    }

    /// Why (`DoorRoom` in crates/models, `MC_door_room_extra_after`): two exporters' gzip
    /// bodies, each with what it may inflate to, that fit one at a time are both stored. The
    /// room to inflate into was taken after the body's, holding it: an exporter holding its
    /// body's room waited for the other's to inflate, and that one for it (an earlier change's review).
    /// Taken in the one admission at the body's first part, the second waits holding nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_gzip_exports_that_fit_one_at_a_time_are_both_stored() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (a, b) = (
            gzip(&protobuf(&[span(1, 1, Some("x"))])),
            gzip(&protobuf(&[span(2, 2, Some("y"))])),
        );
        // (room for both bodies and one inflation, less a byte)
        let room = MAX_REQUEST + a.len() + b.len() - 1;
        let (door, at): (Arc<Http>, _) = door_to(node_at, |h| {
            h.body_timeout = Duration::from_secs(10);
            h.admitted = icecore_wire::rpc::Meter::new(room);
        })
        .await;
        // b's head and the first half of its body, then a whole, then the rest of b
        let mut slow = TcpStream::connect(at).await.unwrap();
        let head = format!(
            "POST /v1/traces HTTP/1.1\r\nauthorization: Bearer acme{PB}\r\ncontent-encoding: gzip\r\nconnection: close\r\ncontent-length: {}\r\n\r\n",
            b.len()
        );
        slow.write_all(&[head.as_bytes(), &b[..b.len() / 2]].concat())
            .await
            .unwrap();
        while door.admitted.held() == 0 {
            tokio::task::yield_now().await;
        }
        let gz = format!("{PB}\r\ncontent-encoding: gzip");
        let whole = tokio::spawn(async move { post(at, "acme", &gz, &a).await.0 });
        // (time for the door to take a's request: slower, the test only passes more easily)
        tokio::time::sleep(Duration::from_millis(300)).await;
        // and a ready append, behind them
        let ready = tokio::spawn(async move {
            let head = "POST /v1/streams/acme/r/events HTTP/1.1\r\nauthorization: Bearer acme";
            ask(at, head, b"r", None).await.0
        });
        slow.write_all(&b[b.len() / 2..]).await.unwrap();
        let mut got = vec![];
        slow.read_to_end(&mut got).await.unwrap();
        let got = String::from_utf8_lossy(&got).to_string();
        assert!(got.starts_with("HTTP/1.1 200"), "{got}");
        assert_eq!(whole.await.unwrap(), 200);
        assert_eq!(ready.await.unwrap(), 200);
        assert_eq!(door.admitted.held(), 0, "all of it given back once stored");
    }

    /// Why: a request's bytes are held among the door's requests in flight for as long as
    /// its spans are: a compressed one as what it may inflate to (else small bodies that
    /// inflate past the door's room hold memory nobody counts), and through the store,
    /// which goes on after an exporter gives up. The store stops between two spans at its
    /// deadline, never mid-append, and the request is told to come back for the rest.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_request_holds_its_room_while_its_spans_are_stored_and_stops_at_its_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (door, at): (Arc<Http>, _) = door_to(node_at, |h| {
            h.body_timeout = Duration::from_millis(200);
            h.admitted = icecore_wire::rpc::Meter::new(MAX_REQUEST + (1 << 20));
        })
        .await;
        let a = protobuf(&[span(1, 1, Some("r"))]);
        let held = door.admitted.admit(2 << 20).await;
        // (room for a plain body, none for what a compressed one may inflate to)
        assert_eq!(post(at, "acme", PB, &a).await.0, 200);
        let gz = format!("{PB}\r\ncontent-encoding: gzip");
        assert_eq!(post(at, "acme", &gz, &gzip(&a)).await.0, 503);
        drop(held);
        assert_eq!(post(at, "acme", &gz, &gzip(&a)).await, (200, vec![]));
        assert_eq!(door.admitted.held(), 0, "all of it given back once stored");
        // more spans than a request may hold; a span with a bad id beside one taken
        let many: Vec<Span> = (0..=MAX_SPANS).map(|_| span(3, 3, None)).collect();
        assert_eq!(post(at, "acme", PB, &protobuf(&many)).await.0, 413);
        let attrs = serde_json::json!([
            { "key": "gen_ai.conversation.id", "value": { "stringValue": "b" } }
        ]);
        let js = serde_json::json!({ "resourceSpans": [{ "scopeSpans": [{ "spans": [
            { "traceId": "04".repeat(15), "spanId": "04".repeat(8), "attributes": attrs },
            { "traceId": "04".repeat(16), "spanId": "05".repeat(8), "attributes": attrs },
        ]}]}]});
        let (status, body) = post(at, "acme", JS, &serde_json::to_vec(&js).unwrap()).await;
        let j: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            (status, &j["partialSuccess"]["rejectedSpans"]),
            (200, &serde_json::json!("1"))
        );
        assert_eq!(events(at, "acme/b").await.len(), 1);
        // a chunked body past the bound
        let head = format!(
            "POST /v1/traces HTTP/1.1\r\nauthorization: Bearer acme{PB}\r\nconnection: close\r\n\
             transfer-encoding: chunked\r\n\r\n"
        );
        let mut s = TcpStream::connect(at).await.unwrap();
        s.write_all(head.as_bytes()).await.unwrap();
        let (mut r, mut w) = s.into_split();
        let writer = tokio::spawn(async move {
            let chunk = [
                format!("{:x}\r\n", 1 << 20).into_bytes(),
                vec![0x0a; 1 << 20],
                b"\r\n".to_vec(),
            ]
            .concat();
            for _ in 0..17 {
                if w.write_all(&chunk).await.is_err() {
                    return;
                }
            }
            let _ = w.write_all(b"0\r\n\r\n").await;
        });
        let mut got = vec![];
        let _ = r.read_to_end(&mut got).await;
        writer.abort();
        assert_eq!(&got[9..12], b"413");
        // the store's deadline: nothing more after it, and 503 for the rest
        let tenant = crate::http::model::tenant_of(&door, 0);
        let spans = vec![span(2, 1, Some("d")), span(2, 2, Some("d"))];
        let got = store(&door, &tenant, spans.clone(), Duration::ZERO).await;
        assert_eq!(got.err().map(|r| r.0.as_u16()), Some(503));
        assert!(events(at, "acme/d").await.is_empty());
        let got = store(&door, &tenant, spans, Duration::from_secs(60)).await;
        assert_eq!(got.ok(), Some((0, String::new())));
        assert_eq!(events(at, "acme/d").await.len(), 2);
        drop(node);
    }
}
