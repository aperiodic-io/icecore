//! The derived Parquet + Delta Log export (E1; the Export model,
//! crates/models/src/export.rs): a node alone writes the events of each export class
//! (`StreamConfig::export`) to an object store as Parquet files, Hive-partitioned by topic and
//! event time, and commits them in a Delta log of its own that DuckDB (`delta_scan`), DataFusion,
//! Spark or Trino read with no Leader0 decoder. It reads the node's log behind what is durable,
//! and `PCAP` (`Uploader::read_cold`) where a tier class's log left the disk first; it never
//! gates local trim, never serves a cursor read, and changes nothing of `tier.rs`.
//!
//! The table, at the store's `<prefix>`: `_delta_log/<version>.json` (protocol, metaData, add,
//! remove, txn: nothing else is written) and the files
//! `topic=<stream>/dt=<YYYY-MM-DD>/[hr=<HH>/]<min_ts>-<max_ts>-<node>-<version>_<n>.parquet`,
//! each written once. Each writer log's watermark is a `txn` (`appId`
//! `leader0:<stream>:<writer>:<epoch>`, `version` the sequence it is exported to), in the same
//! version as the files that take it there.
//!
//! The model's rules, and the code each is:
//!
//!   durable       `Exporter::read_log`: only below `Wal::sync`'s LSN
//!   window        `Seen::admit`: an id exported within the window, by accept time, is skipped
//!   rebuild       `Exporter::rebuild`: a restarted exporter indexes the files in the window first
//!   deletes       `Exporter::follow`: a file of a deleted stream's logs is removed
//!   drop_deleted  `Exporter::flush`: no row of a log its stream is deleted below is written
//!   expire        `Exporter::follow` (`max_accept_ms` past `remote_retention_ms`), `flush`
//!   file_level    `Exporter::follow`: a file goes once its newest row expires, whole
//!   atomic        `Exporter::commit`: a version holds the files and the watermarks they reach
//!   create        `Exporter::commit`: `PutMode::Create`; refused, the table is read again
//!   read_cold     `Exporter::read_log`: a tier class's trimmed sequences from `PCAP`
//!   count_skipped `Exporter::read_log`: a `tier: false` class's, counted (`skipped`)
//!
//! E2 (the `ExportParts` model): a key (`export.key`) partitions a topic's files by a value of
//! each event, and promoted columns (`export.columns`) follow the envelope:
//!
//!   cap, overflow `Exporter::hold`: `max_open_partitions` a commit, the rest to `_other`
//!   reserve       `key_value`: a value that starts with `_` gets one more, so none is `_other`

use crate::node::LocalNode;
use crate::obj::Bucket;
use crate::proto::{Batch, LogId};
use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use object_store::path::Path;
use object_store::{ObjectStore, PutMode};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

/// Where and how a node exports its export classes (`NodeConfig::export`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExportConfig {
    /// `s3://bucket/prefix`, or `file:///dir`: the Delta table's root.
    pub url: String,
    /// The store's options by `object_store`'s names, over the `AWS_*` variables.
    #[serde(default)]
    pub options: BTreeMap<String, String>,
    /// What one call to the store may take, its retries included.
    #[serde(default = "timeout_ms")]
    pub timeout_ms: u64,
    /// How often a pass runs.
    #[serde(default = "interval_ms")]
    pub interval_ms: u64,
    /// What is read is written once it holds this many bytes of events...
    #[serde(default = "target_file_bytes")]
    pub target_file_bytes: u64,
    /// ... or once its oldest has waited this long (ms).
    #[serde(default = "max_delay_ms")]
    pub max_delay_ms: u64,
    /// Partition by hour too (`hr=<HH>` under `dt=`). Fixed for a table: a node refuses a table
    /// made the other way.
    #[serde(default)]
    pub hour: bool,
    /// The dedup window the export skips a copy of an id within, by accept time, as the
    /// consumers' is. None: the node's `dedup_window_ms`; both none, nothing is skipped.
    #[serde(default)]
    pub dedup_window_ms: Option<u64>,
    /// A file removed (a deleted stream's, or expired) is deleted from the store this long after:
    /// a reader of the version before still finds it.
    #[serde(default = "compact_grace_ms")]
    pub compact_grace_ms: u64,
    /// A partition key under the topic (`topic=<stream>/<name>=<value>/dt=...`): a value taken
    /// from each event, as it is or as one of `hash` buckets. Fixed for a table.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<KeyConfig>,
    /// Typed columns after the envelope, each a value taken from each event (null where it has
    /// none). Fixed for a table.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<Column>,
    /// At most this many key partitions a commit opens (every topic's and day's together, null's
    /// too); an event whose value would open another goes to its topic's and day's `_other`.
    #[serde(default = "max_open_partitions")]
    pub max_open_partitions: usize,
    /// What the table holds: each event as it is (the envelope), or the spans the gateway
    /// stored (`otel_traces`), whose partitions and columns are then fixed (`preset`).
    #[serde(default)]
    pub kind: ExportKind,
    /// A partition's files under `target_file_bytes` are merged into one (up to
    /// `target_file_bytes`) once it holds this many (0: never).
    #[serde(default = "compact_files")]
    pub compact_files: usize,
    /// A Parquet checkpoint of the Delta log every this many commits, and `_last_checkpoint`
    /// naming it, so a reader's start reads one file and the commits since (0: none).
    #[serde(default = "checkpoint_interval")]
    pub checkpoint_interval: u64,
}

/// What an export's table holds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExportKind {
    #[default]
    Envelope,
    /// OpenTelemetry spans as the gateway stores them, two tables a scope (E5): `spans`
    /// (partitioned by `service_name` and the hour, a span's fields as columns, its messages
    /// as the hashes of each, sorted by conversation and start, Bloom filters on `trace_id` and
    /// `conversation_id`) and `messages` (each distinct message once a topic and day).
    #[cfg(feature = "agents")]
    OtelTraces,
}

/// Where a value comes from in an event.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Source {
    /// Its dedup key, as UTF-8 (none: no key).
    DedupKey,
    /// A JSON pointer (RFC 6901, `/a/b`) into its payload, a JSON document.
    Json(String),
    /// An attribute of a span the OTLP door stored (`span_json`'s `attributes`, by its key).
    #[cfg(feature = "agents")]
    Otlp(String),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyConfig {
    /// The partition column's name.
    pub name: String,
    pub from: Source,
    /// The value's bucket of this many (`Hash(N)`: `xxh3(value) % N`), not the value itself
    /// (`Identity`).
    #[serde(default)]
    pub hash: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Column {
    pub name: String,
    pub from: Source,
    #[serde(rename = "type")]
    pub kind: Kind,
}

/// A promoted column's type.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    String,
    Long,
    Double,
    /// A JSON object's members, each value as text (a string as it is, any other as its JSON,
    /// null as null): Parquet's `MAP<string, string>`.
    Map,
    /// A list of messages (or a string of one), each as its hash (`messages`): Parquet's
    /// `LIST<string>`.
    #[cfg(feature = "agents")]
    Hashes,
}

/// A promoted column's value.
#[derive(Clone, Debug, PartialEq)]
pub enum Val {
    Str(String),
    Long(i64),
    Double(f64),
    Map(Vec<(String, Option<String>)>),
    List(Vec<String>),
}

impl Val {
    /// Its value as a column of its kind holds it (`Kind::of` makes it of that kind).
    fn text(self) -> Option<parquet::data_type::ByteArray> {
        let Val::Str(s) = self else { return None };
        Some(s.into_bytes().into())
    }
    fn long(self) -> Option<i64> {
        let Val::Long(l) = self else { return None };
        Some(l)
    }
    fn double(self) -> Option<f64> {
        let Val::Double(d) = self else { return None };
        Some(d)
    }
}

impl Source {
    /// The value an event carries here (`doc`: its payload as JSON, if it is).
    pub fn take(&self, key: &[u8], doc: Option<&serde_json::Value>) -> Option<serde_json::Value> {
        let v = match self {
            Source::DedupKey if key.is_empty() => return None,
            Source::DedupKey => String::from_utf8_lossy(key).into_owned().into(),
            Source::Json(p) => doc?.pointer(p)?.clone(),
            #[cfg(feature = "agents")]
            Source::Otlp(a) => {
                let doc = doc?;
                let field = || Some(OTLP_FIELDS.iter().find(|(k, _)| k == a)?.1);
                (doc.get("attributes").and_then(|x| x.get(a)))
                    .or_else(|| doc.get(field()?))?
                    .clone()
            }
        };
        (!v.is_null()).then_some(v)
    }
}

/// The GenAI attributes a span the OTLP door stored as version 3 holds as fields of their own,
/// by its attribute's key (the gateway's `otlp::TYPED`, and the messages, `otlp::Content`): a
/// `Source::Otlp` takes them by the key, as of a span of version 1 or 2.
#[cfg(feature = "agents")]
const OTLP_FIELDS: [(&str, &str); 9] = [
    ("gen_ai.conversation.id", "conversationId"),
    ("gen_ai.operation.name", "operationName"),
    ("gen_ai.provider.name", "providerName"),
    ("gen_ai.system", "system"),
    ("gen_ai.request.model", "requestModel"),
    ("gen_ai.usage.input_tokens", "inputTokens"),
    ("gen_ai.usage.output_tokens", "outputTokens"),
    ("gen_ai.input.messages", "inputMessages"),
    ("gen_ai.output.messages", "outputMessages"),
];

/// Whether a stored event is a trace-codec event's first chunk, as the gateway writes each
/// event of a stream not raw: a whole or first chunk's tag, the codec's version, its `back` (a
/// varint), then a zstd frame's magic (`icecore_codec`'s layout).
#[cfg(feature = "agents")]
fn encoded(p: &[u8]) -> bool {
    use crate::chunks::{FIRST, WHOLE};
    let head = matches!(p, [WHOLE | FIRST, v, ..] if *v == crate::extents::VERSION);
    let back = (p.iter().skip(2)).position(|b| b & 0x80 == 0);
    head && back.is_some_and(|n| p.get(3 + n..7 + n) == Some(&[0x28, 0xb5, 0x2f, 0xfd][..]))
}

/// A value as text: a string as it is, any other as its JSON.
fn text(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::String(s) => s.clone(),
        v => v.to_string(),
    }
}

impl Kind {
    fn of(self, v: &serde_json::Value) -> Option<Val> {
        let parsed = || text(v);
        match self {
            Kind::String => Some(Val::Str(text(v))),
            Kind::Long => v.as_i64().or_else(|| parsed().parse().ok()).map(Val::Long),
            Kind::Double => v
                .as_f64()
                .or_else(|| parsed().parse().ok())
                .map(Val::Double),
            Kind::Map => Some(Val::Map(
                (v.as_object()?.iter())
                    .map(|(k, v)| (k.clone(), (!v.is_null()).then(|| text(v))))
                    .collect(),
            )),
            #[cfg(feature = "agents")]
            Kind::Hashes => Some(Val::List(messages(v).iter().map(|m| hex(m.hash)).collect())),
        }
    }

    /// Its type as Delta's schema says it.
    fn delta(self) -> serde_json::Value {
        match self {
            Kind::String => "string".into(),
            Kind::Long => "long".into(),
            Kind::Double => "double".into(),
            Kind::Map => serde_json::json!({
                "type": "map", "keyType": "string", "valueType": "string", "valueContainsNull": true,
            }),
            #[cfg(feature = "agents")]
            Kind::Hashes => serde_json::json!({
                "type": "array", "elementType": "string", "containsNull": false,
            }),
        }
    }
}

/// A message of a conversation, as the messages table holds it: its hash (BLAKE3-128 of its
/// role and content), role, content, when it was first seen (ns) and its conversation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    pub hash: u128,
    /// Its `role` when a string (None: none, or one of another type, kept in `content`).
    pub role: Option<String>,
    pub content: String,
    pub first_seen_ns: i64,
    pub conversation_id: Option<String>,
}

/// A message's hash: BLAKE3 of its role (whether it has one, then its length, so no role cut
/// into the content names another message, and none is the empty one) and its content, the
/// first 128 bits.
#[cfg(feature = "agents")]
pub fn hash_of(role: Option<&str>, content: &str) -> u128 {
    let mut h = blake3::Hasher::new();
    if let Some(role) = role {
        h.update(&[1]);
        h.update(&(role.len() as u64).to_le_bytes());
        h.update(role.as_bytes());
    } else {
        h.update(&[0]);
    }
    h.update(content.as_bytes());
    let b = h.finalize();
    u128::from_be_bytes(b.as_bytes()[..16].try_into().expect("16 bytes"))
}

#[cfg(feature = "agents")]
/// A hash as the tables say it: 32 lower-case hex digits.
pub fn hex(h: u128) -> String {
    format!("{h:032x}")
}

/// The messages of a span's list (a JSON array, or a string of one: a span stored before
/// version 3): each its role (a string's; any other `role` stays in the content, so `1` and
/// `"1"`, or `null` and none, are two messages: review of an earlier change) and content, the message less
/// its role as JSON (keys sorted: one message one text), and its hash. None for a value of no
/// list.
#[cfg(feature = "agents")]
pub fn messages(v: &serde_json::Value) -> Vec<Message> {
    let parsed;
    let v = match v {
        serde_json::Value::String(s) => match serde_json::from_str(s) {
            Ok(p) => {
                parsed = p;
                &parsed
            }
            Err(_) => return vec![],
        },
        v => v,
    };
    let Some(list) = v.as_array() else {
        return vec![];
    };
    (list.iter())
        .map(|m| {
            let (role, content) = match m {
                serde_json::Value::Object(o) => {
                    let mut rest = o.clone();
                    let role = o.get("role").and_then(|r| r.as_str()).map(str::to_string);
                    if role.is_some() {
                        rest.remove("role");
                    }
                    (role, serde_json::Value::Object(rest).to_string())
                }
                m => (None, m.to_string()),
            };
            Message {
                hash: hash_of(role.as_deref(), &content),
                role,
                content,
                first_seen_ns: 0,
                conversation_id: None,
            }
        })
        .collect()
}

/// The overflow's key value (`max_open_partitions`), and the directory of a null one (Hive's).
pub const OTHER: &str = "_other";
pub const NULL_DIR: &str = "__HIVE_DEFAULT_PARTITION__";

/// A key's value as its partition says it: one that starts with `_` gets one more, so none is
/// `_other` (the overflow's) and none is named as Hive's null (the Export model's `reserve`).
pub fn key_value(v: &str) -> String {
    match v.starts_with('_') {
        true => format!("_{v}"),
        false => v.to_string(),
    }
}

impl KeyConfig {
    /// The partition value of an event's key (None: it has none, Hive's null).
    fn value(&self, key: &[u8], doc: Option<&serde_json::Value>) -> Option<String> {
        // (an empty value is null: every engine reads an empty partition value so)
        let v = Some(text(&self.from.take(key, doc)?)).filter(|v| !v.is_empty())?;
        Some(match self.hash {
            Some(n) => (xxhash_rust::xxh3::xxh3_64(v.as_bytes()) % n.max(1) as u64).to_string(),
            None => key_value(&v),
        })
    }
}

/// The names a column of the table already has: the envelope's and the partitions'.
const NAMES: [&str; 11] = [
    "stream",
    "writer",
    "epoch",
    "seq",
    "event_time_us",
    "accept_ms",
    "key",
    "payload",
    "topic",
    "dt",
    "hr",
];

impl ExportConfig {
    /// The table this config makes: its partitions and its schema.
    fn layout(&self) -> Layout {
        Layout {
            key: self.key.as_ref().map(|k| k.name.clone()),
            hour: self.hour,
        }
    }

    /// The table a kind fixes: `otel_traces`' partitions and columns (none may be set), the
    /// fields of a span the gateway stored (its `span_json`).
    pub fn preset(&mut self) -> Result<()> {
        #[cfg(feature = "agents")]
        if self.kind == ExportKind::OtelTraces {
            ensure!(
                self.key.is_none() && self.columns.is_empty(),
                "export.kind otel_traces: its partitions and columns are its own (no key, no columns)"
            );
            let json = |p: &str| Source::Json(p.into());
            self.key = Some(KeyConfig {
                name: "service_name".into(),
                from: json("/resource/service.name"),
                hash: None,
            });
            self.hour = true;
            let col = |name: &str, p: &str, kind| Column {
                name: name.into(),
                from: json(p),
                kind,
            };
            let otlp = |name: &str, a: &str, kind| Column {
                name: name.into(),
                from: Source::Otlp(a.into()),
                kind,
            };
            self.columns = vec![
                col("trace_id", "/traceId", Kind::String),
                col("span_id", "/spanId", Kind::String),
                col("parent_span_id", "/parentSpanId", Kind::String),
                col("name", "/name", Kind::String),
                col("kind", "/kind", Kind::Long),
                col("start_time_unix_nano", "/startTimeUnixNano", Kind::Long),
                col("end_time_unix_nano", "/endTimeUnixNano", Kind::Long),
                col("status_code", "/status/code", Kind::Long),
                col("status_message", "/status/message", Kind::String),
                col("span_attributes", "/attributes", Kind::Map),
                col("resource_attributes", "/resource", Kind::Map),
                otlp("conversation_id", "gen_ai.conversation.id", Kind::String),
                otlp("operation_name", "gen_ai.operation.name", Kind::String),
                otlp("provider_name", "gen_ai.provider.name", Kind::String),
                otlp("gen_ai_system", "gen_ai.system", Kind::String),
                otlp("request_model", "gen_ai.request.model", Kind::String),
                otlp("input_tokens", "gen_ai.usage.input_tokens", Kind::Long),
                otlp("output_tokens", "gen_ai.usage.output_tokens", Kind::Long),
                otlp("input_messages", "gen_ai.input.messages", Kind::Hashes),
                otlp("output_messages", "gen_ai.output.messages", Kind::Hashes),
                col("events", "/events", Kind::String),
                col("links", "/links", Kind::String),
                col(
                    "dropped_attributes_count",
                    "/droppedAttributesCount",
                    Kind::Long,
                ),
                col("dropped_events_count", "/droppedEventsCount", Kind::Long),
                col("dropped_links_count", "/droppedLinksCount", Kind::Long),
                // (a log record's, `"signal": "log"`: its time, severity, event and body)
                col("signal", "/signal", Kind::String),
                col("time_unix_nano", "/timeUnixNano", Kind::Long),
                col("severity_text", "/severityText", Kind::String),
                col("event_name", "/eventName", Kind::String),
                col("body", "/body", Kind::String),
            ];
        }
        Ok(())
    }

    /// Refuses names a column cannot take (a-z, 0-9 and `_`, not starting with a digit, not the
    /// envelope's or a partition's, each once), and a key of 0 buckets.
    pub fn check(&self) -> Result<()> {
        let names = (self.key.iter().map(|k| &k.name)).chain(self.columns.iter().map(|c| &c.name));
        let mut seen = std::collections::BTreeSet::new();
        for n in names {
            let ok = !n.is_empty()
                && n.bytes()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
                && !n.as_bytes()[0].is_ascii_digit()
                && !NAMES.contains(&n.as_str());
            ensure!(
                ok && seen.insert(n),
                "export: a column named {n:?}: a-z, 0-9 and _, once, not one of {NAMES:?}"
            );
        }
        ensure!(
            self.key.as_ref().is_none_or(|k| k.hash != Some(0)),
            "export.key.hash: at least 1 bucket"
        );
        // (a list of messages as hashes names rows of a messages table: otel_traces' alone,
        // review of an earlier change)
        #[cfg(feature = "agents")]
        ensure!(
            self.kind == ExportKind::OtelTraces
                || self.columns.iter().all(|c| c.kind != Kind::Hashes),
            "export.columns: type hashes is kind otel_traces' own"
        );
        let from = (self.key.iter().map(|k| &k.from)).chain(self.columns.iter().map(|c| &c.from));
        for f in from {
            if let Source::Json(p) = f {
                ensure!(
                    p.is_empty() || p.starts_with('/'),
                    "export: {p:?} is no JSON pointer (/a/b)"
                );
            }
        }
        Ok(())
    }
}

fn timeout_ms() -> u64 {
    10_000
}
fn interval_ms() -> u64 {
    5_000
}
fn target_file_bytes() -> u64 {
    128 << 20
}
fn max_delay_ms() -> u64 {
    300_000
}
fn compact_grace_ms() -> u64 {
    60_000
}
fn max_open_partitions() -> usize {
    1024
}
fn compact_files() -> usize {
    10
}
fn checkpoint_interval() -> u64 {
    10
}

/// The characters a partition value keeps as they are; any other byte is `%XX` (Hive's).
fn plain(c: u8) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.')
}

/// A byte as a directory names it: itself if plain, else `%XX` (upper case), and its length.
fn escaped(c: u8) -> ([u8; 3], usize) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    match plain(c) {
        true => ([c, 0, 0], 1),
        false => ([b'%', HEX[(c >> 4) as usize], HEX[(c & 15) as usize]], 3),
    }
}

/// The byte `b` starts with as `escaped` writes it, and its length, or why no byte's escape
/// starts it (a byte escaped needlessly, a lower-case or cut `%XX`, a byte no escape writes).
fn unescaped(b: &[u8]) -> Result<(u8, usize), &'static str> {
    let hex = |x: u8| match x {
        b'0'..=b'9' => Some(x - b'0'),
        b'A'..=b'F' => Some(x - b'A' + 10),
        _ => None,
    };
    match b {
        [b'%', h, l, ..] => {
            let v = hex(*h).zip(hex(*l)).ok_or("a bad escape")?;
            let v = v.0 << 4 | v.1;
            match plain(v) {
                true => Err("an escape of a plain byte"),
                false => Ok((v, 3)),
            }
        }
        [c, ..] if plain(*c) => Ok((*c, 1)),
        _ => Err("a byte no escape writes"),
    }
}

/// A partition value as its directory names it.
pub fn escape(v: &str) -> String {
    let mut out = String::with_capacity(v.len());
    for &c in v.as_bytes() {
        let (e, n) = escaped(c);
        out.extend(e[..n].iter().map(|&x| x as char));
    }
    out
}

/// A key partition's directory value (the sanitiser): its value escaped, or Hive's null.
/// Never with a `/` (its segment, `<name>=<this>`, is never `.` or `..` either), never
/// `_other` or Hive's null for a value (`key_value`), and one value one directory (`props`,
/// `proofs`).
pub fn key_dir(v: Option<&str>) -> String {
    v.map_or_else(|| NULL_DIR.to_string(), escape)
}

/// The partition value a directory names, or why it names none: what `escape` writes and
/// nothing else (a byte escaped needlessly, a lower-case or cut `%XX`, a byte no escape
/// writes, or not UTF-8).
pub fn unescape(s: &str) -> Result<String, &'static str> {
    let (b, mut out, mut i) = (s.as_bytes(), Vec::with_capacity(s.len()), 0);
    while i < b.len() {
        let (v, n) = unescaped(&b[i..])?;
        out.push(v);
        i += n;
    }
    String::from_utf8(out).map_err(|_| "not UTF-8")
}

/// The day (`YYYY-MM-DD`) and hour of `us` microseconds since the epoch, UTC.
pub fn day_hour(us: u64) -> (String, u8) {
    let secs = us / 1_000_000;
    let (days, hour) = ((secs / 86_400) as i64, (secs % 86_400 / 3600) as u8);
    // (civil from days: Howard Hinnant's algorithm)
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    (format!("{y:04}-{m:02}-{d:02}"), hour)
}

/// A table's partitions: `topic`, its key's column (if any), `dt`, `hr` (with `hour`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Layout {
    pub key: Option<String>,
    pub hour: bool,
}

impl Layout {
    /// Its partition columns, in order.
    pub fn columns(&self) -> Vec<String> {
        let mut c = vec!["topic".to_string()];
        c.extend(self.key.clone());
        c.push("dt".into());
        if self.hour {
            c.push("hr".into());
        }
        c
    }

    /// The layout of a table partitioned by `cols`, or why it is none this node writes.
    fn of_columns(cols: &[String]) -> Result<Layout> {
        let hour = cols.last().is_some_and(|c| c == "hr");
        let mid = &cols[..cols.len() - usize::from(hour)];
        let key = match mid {
            [t, d] if t == "topic" && d == "dt" => None,
            [t, k, d] if t == "topic" && d == "dt" && !NAMES.contains(&k.as_str()) => {
                Some(k.clone())
            }
            _ => bail!("a Delta table partitioned by {cols:?}, not as this node writes"),
        };
        Ok(Layout { key, hour })
    }
}

/// A file's partition: its topic, its key's value (with a key: Hive's null for none), its
/// day and hour (with `hour`).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Part {
    pub topic: String,
    pub key: Option<(String, Option<String>)>,
    pub dt: String,
    pub hr: Option<u8>,
}

impl Part {
    /// Its directory under the table, as Hive names it.
    pub fn dir(&self) -> String {
        let mut d = format!("topic={}", escape(&self.topic));
        if let Some((name, v)) = &self.key {
            d.push_str(&format!("/{name}={}", key_dir(v.as_deref())));
        }
        d.push_str(&format!("/dt={}", escape(&self.dt)));
        if let Some(h) = self.hr {
            d.push_str(&format!("/hr={h:02}"));
        }
        d
    }

    /// Its values, as a Delta `add` says them (null: Hive's null).
    pub fn values(&self) -> BTreeMap<String, Option<String>> {
        let mut v = BTreeMap::from([
            ("topic".to_string(), Some(self.topic.clone())),
            ("dt".to_string(), Some(self.dt.clone())),
        ]);
        if let Some((name, k)) = &self.key {
            v.insert(name.clone(), k.clone());
        }
        if let Some(h) = self.hr {
            v.insert("hr".into(), Some(format!("{h:02}")));
        }
        v
    }

    /// The partition of a file's path within the table (its URI, as an `add` says it), or why
    /// it names none.
    pub fn of_path(path: &str, layout: &Layout) -> Result<Part, &'static str> {
        // (an add's path is a URI: the directory's own `%` is `%25` in it, and no other
        // escape is written)
        let path = un_uri(path)?;
        let mut parts = path.split('/');
        let mut field = |name: &str| {
            let p = parts.next().ok_or("a path cut short")?;
            let v = p.strip_prefix(name).ok_or("a partition out of place")?;
            unescape(v.strip_prefix('=').ok_or("a partition out of place")?)
        };
        let topic = field("topic")?;
        let key = match &layout.key {
            Some(name) => {
                let v = field(name)?;
                let v = match v == NULL_DIR {
                    true => None,
                    false => Some(v),
                };
                let reserved = v
                    .as_deref()
                    .is_some_and(|v| v.starts_with('_') && v != OTHER && !v.starts_with("__"));
                if reserved {
                    return Err("a key value no partition writes");
                }
                Some((name.clone(), v))
            }
            None => None,
        };
        let dt = field("dt")?;
        let hr = match layout.hour {
            true => {
                let h = field("hr")?;
                let ok = h.len() == 2 && h.bytes().all(|c| c.is_ascii_digit());
                Some(
                    h.parse()
                        .ok()
                        .filter(|&h: &u8| ok && h < 24)
                        .ok_or("a bad hour")?,
                )
            }
            false => None,
        };
        let name = parts.next().ok_or("a path without a file")?;
        if parts.next().is_some() || !name.ends_with(".parquet") || name.contains('%') {
            return Err("a path that names no file of a partition");
        }
        Ok(Part { topic, key, dt, hr })
    }
}

/// A path within the table as an `add` names it (a URI: the escapes' `%` is `%25`).
pub fn uri(path: &str) -> String {
    path.replace('%', "%25")
}

/// The path within the table an `add`'s URI names (`uri`'s), or why it names none.
pub fn un_uri(uri: &str) -> Result<String, &'static str> {
    let (mut out, mut rest) = (String::with_capacity(uri.len()), uri);
    while let Some(i) = rest.find('%') {
        out.push_str(&rest[..i]);
        rest = rest[i..]
            .strip_prefix("%25")
            .ok_or("an escape no add writes")?;
        out.push('%');
    }
    out.push_str(rest);
    Ok(out)
}

/// The `appId` of a writer log's watermark (its `txn`): the stream's length first, so a `:`
/// in a name cuts no other log's.
pub fn app_id(log: &LogId) -> String {
    let (s, w, e) = (&log.stream, &log.writer, log.epoch);
    format!("leader0:{}:{s}:{w}:{e}", s.len())
}

/// One line of a Delta commit: one action (or, read, one this node does not write, ignored).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Action {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol: Option<Protocol>,
    #[serde(default, rename = "metaData", skip_serializing_if = "Option::is_none")]
    pub meta: Option<Meta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub add: Option<Add>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remove: Option<Remove>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub txn: Option<Txn>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Protocol {
    pub min_reader_version: u32,
    pub min_writer_version: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Meta {
    pub id: String,
    pub format: Format,
    pub schema_string: String,
    pub partition_columns: Vec<String>,
    #[serde(default)]
    pub configuration: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_time: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Format {
    pub provider: String,
    #[serde(default)]
    pub options: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Add {
    pub path: String,
    pub partition_values: BTreeMap<String, Option<String>>,
    pub size: u64,
    pub modification_time: u64,
    pub data_change: bool,
    /// `maxAcceptMs` and `maxEpoch` of its rows: what retention and deletes go by.
    #[serde(default)]
    pub tags: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Remove {
    pub path: String,
    pub deletion_timestamp: u64,
    pub data_change: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Txn {
    pub app_id: String,
    pub version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_updated: Option<u64>,
}

/// A commit's bytes: an action a line.
pub fn encode(actions: &[Action]) -> Vec<u8> {
    let mut out = vec![];
    for a in actions {
        serde_json::to_writer(&mut out, a).expect("an action encodes");
        out.push(b'\n');
    }
    out
}

/// The envelope (an earlier change's v1 schema), by name and Delta type.
const ENVELOPE: [(&str, &str); 8] = [
    ("stream", "string"),
    ("writer", "string"),
    ("epoch", "long"),
    ("seq", "long"),
    ("event_time_us", "long"),
    ("accept_ms", "long"),
    ("key", "binary"),
    ("payload", "binary"),
];

impl ExportConfig {
    /// The table's schema, as Delta says it: the envelope, the promoted columns, then the
    /// partitions (strings).
    /// Refuses a table partitioned or typed otherwise than this export's: they are fixed.
    fn fits(&self, table: &Table) -> Result<()> {
        // (an `otel_traces` table of E3's, its attributes strings: by name, with what to do;
        // review of an earlier change)
        #[cfg(feature = "agents")]
        {
            let e3 = |s: &str| {
                let s: serde_json::Value = serde_json::from_str(s).unwrap_or_default();
                (s["fields"].as_array().into_iter().flatten())
                    .any(|f| f["name"] == "span_attributes" && f["type"] == "string")
            };
            ensure!(
                !(self.kind == ExportKind::OtelTraces && table.schema.as_deref().is_some_and(e3)),
                "the Delta table at {} is an otel_traces table made before E4 (its attributes \
                 strings, no messages): a table's columns are fixed, so export to a new url",
                self.url
            );
        }
        ensure!(
            table.layout == Some(self.layout())
                && table.schema.as_deref() == Some(&self.schema_string()),
            "the Delta table at {} is partitioned or typed otherwise than export's hour, key and \
             columns say: they are fixed for a table",
            self.url
        );
        Ok(())
    }

    fn schema_string(&self) -> String {
        let field = |name: &str, t: serde_json::Value| serde_json::json!({"name": name, "type": t, "nullable": true, "metadata": {}});
        let mut fields: Vec<serde_json::Value> = ENVELOPE
            .iter()
            .map(|(n, t)| field(n, (*t).into()))
            .collect();
        fields.extend(self.columns.iter().map(|c| field(&c.name, c.kind.delta())));
        fields.extend(
            self.layout()
                .columns()
                .iter()
                .map(|c| field(c, "string".into())),
        );
        serde_json::json!({"type": "struct", "fields": fields}).to_string()
    }
}

/// A live file of the table: what follows its partition, and its tags.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct File {
    pub topic: String,
    pub size: u64,
    pub max_accept_ms: u64,
    pub max_epoch: u64,
}

/// The table as its log says, replayed (`apply`, a commit at a time).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Table {
    /// The next version to commit.
    pub next: u64,
    /// Its partitions and schema, as its metaData says (None: none read yet).
    pub layout: Option<Layout>,
    pub schema: Option<String>,
    pub files: BTreeMap<String, File>,
    /// Files removed, and when: deleted from the store `compact_grace_ms` after.
    pub removed: BTreeMap<String, u64>,
    pub txns: HashMap<String, u64>,
    /// Its protocol and metaData as last committed: what a checkpoint says of it.
    pub protocol: Option<Protocol>,
    pub meta: Option<Meta>,
}

impl Table {
    /// Applies commit `bytes`, version `self.next`, or says why it is no commit this node
    /// reads: a line that is not a whole action, a first commit with no protocol, a protocol
    /// past (1, 2), a schema partitioned otherwise than its first, or an `add` whose path is not
    /// its partition's.
    pub fn apply(&mut self, bytes: &[u8]) -> Result<()> {
        let text = std::str::from_utf8(bytes).context("a commit not UTF-8")?;
        ensure!(text.ends_with('\n'), "a commit cut short");
        let mut next = self.clone();
        let mut protocol = self.next > 0;
        for line in text.lines() {
            let a: Action = serde_json::from_str(line).context("a commit's line")?;
            if let Some(p) = a.protocol {
                protocol = true;
                next.protocol = Some(p.clone());
                ensure!(
                    p.min_reader_version <= 1 && p.min_writer_version <= 2,
                    "a Delta table of protocol ({}, {}): this node writes (1, 2)",
                    p.min_reader_version,
                    p.min_writer_version
                );
            }
            if let Some(m) = a.meta {
                let layout = Layout::of_columns(&m.partition_columns)?;
                ensure!(
                    next.layout.as_ref().is_none_or(|l| *l == layout)
                        && next.schema.as_ref().is_none_or(|s| *s == m.schema_string),
                    "a Delta table whose partitions or schema changed"
                );
                (next.layout, next.schema) = (Some(layout), Some(m.schema_string.clone()));
                next.meta = Some(m);
            }
            if let Some(add) = a.add {
                let layout = next
                    .layout
                    .as_ref()
                    .context("an add before the table's metaData")?;
                let part = Part::of_path(&add.path, layout).map_err(anyhow::Error::msg)?;
                ensure!(
                    part.values() == add.partition_values,
                    "{}: not the partition its path says",
                    add.path
                );
                let tag = |k: &str| -> Result<u64> {
                    let v = add
                        .tags
                        .get(k)
                        .with_context(|| format!("{}: no {k}", add.path))?;
                    Ok(v.parse()?)
                };
                let file = File {
                    topic: part.topic,
                    size: add.size,
                    max_accept_ms: tag("maxAcceptMs")?,
                    max_epoch: tag("maxEpoch")?,
                };
                next.removed.remove(&add.path);
                next.files.insert(add.path, file);
            }
            if let Some(r) = a.remove {
                next.files.remove(&r.path);
                next.removed.insert(r.path, r.deletion_timestamp);
            }
            if let Some(t) = a.txn {
                next.txns.insert(t.app_id, t.version);
            }
        }
        ensure!(
            next.layout.is_some(),
            "a Delta log whose first commit has no metaData"
        );
        ensure!(protocol, "a Delta table whose first commit has no protocol");
        next.next += 1;
        *self = next;
        Ok(())
    }
}

/// The Delta checkpoint's Parquet schema: an action a row, the fields this node writes.
const CHECKPOINT: &str = "message spark_schema {
  OPTIONAL group txn { OPTIONAL BYTE_ARRAY appId (UTF8); OPTIONAL INT64 version; OPTIONAL INT64 lastUpdated; }
  OPTIONAL group add { OPTIONAL BYTE_ARRAY path (UTF8); OPTIONAL group partitionValues (MAP) { REPEATED group key_value { REQUIRED BYTE_ARRAY key (UTF8); OPTIONAL BYTE_ARRAY value (UTF8); } } OPTIONAL INT64 size; OPTIONAL INT64 modificationTime; OPTIONAL BOOLEAN dataChange; OPTIONAL group tags (MAP) { REPEATED group key_value { REQUIRED BYTE_ARRAY key (UTF8); OPTIONAL BYTE_ARRAY value (UTF8); } } }
  OPTIONAL group remove { OPTIONAL BYTE_ARRAY path (UTF8); OPTIONAL INT64 deletionTimestamp; OPTIONAL BOOLEAN dataChange; }
  OPTIONAL group metaData { OPTIONAL BYTE_ARRAY id (UTF8); OPTIONAL group format { OPTIONAL BYTE_ARRAY provider (UTF8); OPTIONAL group options (MAP) { REPEATED group key_value { REQUIRED BYTE_ARRAY key (UTF8); OPTIONAL BYTE_ARRAY value (UTF8); } } } OPTIONAL BYTE_ARRAY schemaString (UTF8); OPTIONAL group partitionColumns (LIST) { REPEATED group list { OPTIONAL BYTE_ARRAY element (UTF8); } } OPTIONAL group configuration (MAP) { REPEATED group key_value { REQUIRED BYTE_ARRAY key (UTF8); OPTIONAL BYTE_ARRAY value (UTF8); } } OPTIONAL INT64 createdTime; }
  OPTIONAL group protocol { OPTIONAL INT32 minReaderVersion; OPTIONAL INT32 minWriterVersion; }
}";

/// One leaf of a checkpoint's column: each row's value (or none) at its definition and
/// repetition levels.
#[derive(Default)]
struct Leaf {
    vals: Vec<Cell>,
    defs: Vec<i16>,
    reps: Vec<i16>,
}

enum Cell {
    Str(String),
    Long(i64),
    Int(i32),
    Bool(bool),
}

impl Leaf {
    /// A scalar `d` deep (its groups and itself optional), of an action present or not.
    fn scalar(&mut self, present: bool, v: Option<Cell>, d: i16) {
        let def = match (present, &v) {
            (false, _) => 0,
            (true, Some(_)) => d,
            (true, None) => d - 1,
        };
        self.vals.extend(v.filter(|_| present));
        self.defs.push(def);
        self.reps.push(0);
    }

    /// A collection's leaf `d` deep (the collection's own group): of an absent action, an
    /// empty collection, or each item repeated after the first; a map's key is required
    /// (`opt` false), a value or a list's element optional.
    fn items(&mut self, present: bool, items: Vec<Option<String>>, d: i16, opt: bool) {
        if !present || items.is_empty() {
            self.defs.push(if present { d } else { 0 });
            self.reps.push(0);
            return;
        }
        for (j, v) in items.into_iter().enumerate() {
            self.defs.push(d + 1 + i16::from(opt && v.is_some()));
            self.reps.push(i16::from(j > 0));
            self.vals.extend(v.map(Cell::Str));
        }
    }
}

/// A table as a Delta checkpoint (a Parquet file, an action a row: its protocol, metaData,
/// watermarks, live files and removed ones), each kind in its own order: one table, one file.
pub fn checkpoint(t: &Table) -> Result<Vec<u8>> {
    use parquet::data_type::{BoolType, ByteArray, ByteArrayType, Int32Type, Int64Type};
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    let schema = Arc::new(parquet::schema::parser::parse_message_type(CHECKPOINT)?);
    let mut actions = vec![
        Action {
            protocol: Some(t.protocol.clone().context("a table of no protocol")?),
            ..Default::default()
        },
        Action {
            meta: Some(t.meta.clone().context("a table of no metaData")?),
            ..Default::default()
        },
    ];
    let mut txns: Vec<_> = t.txns.iter().collect();
    txns.sort();
    actions.extend(txns.into_iter().map(|(a, &v)| Action {
        txn: Some(Txn {
            app_id: a.clone(),
            version: v,
            last_updated: None,
        }),
        ..Default::default()
    }));
    let layout = t.layout.as_ref().context("a table of no metaData")?;
    for (path, f) in &t.files {
        let part = Part::of_path(path, layout).map_err(anyhow::Error::msg)?;
        actions.push(Action {
            add: Some(Add {
                path: path.clone(),
                partition_values: part.values(),
                size: f.size,
                modification_time: 0,
                data_change: true,
                tags: BTreeMap::from([
                    ("maxAcceptMs".into(), f.max_accept_ms.to_string()),
                    ("maxEpoch".into(), f.max_epoch.to_string()),
                ]),
            }),
            ..Default::default()
        });
    }
    actions.extend(t.removed.iter().map(|(path, &at)| Action {
        remove: Some(Remove {
            path: path.clone(),
            deletion_timestamp: at,
            data_change: false,
        }),
        ..Default::default()
    }));
    let mut leaf: Vec<Leaf> = (0..25).map(|_| Leaf::default()).collect();
    let s = |v: &str| Some(Cell::Str(v.to_string()));
    let l = |v: u64| Some(Cell::Long(v as i64));
    let keys = |m: &BTreeMap<String, Option<String>>| m.keys().cloned().map(Some).collect();
    let vals = |m: &BTreeMap<String, Option<String>>| m.values().cloned().collect();
    let some = |m: &BTreeMap<String, String>| -> BTreeMap<String, Option<String>> {
        m.iter()
            .map(|(k, v)| (k.clone(), Some(v.clone())))
            .collect()
    };
    for a in &actions {
        let (tx, ad, r, m, p) = (&a.txn, &a.add, &a.remove, &a.meta, &a.protocol);
        let (t, ad_, r_, m_) = (tx.is_some(), ad.is_some(), r.is_some(), m.is_some());
        leaf[0].scalar(t, tx.as_ref().and_then(|x| s(&x.app_id)), 2);
        leaf[1].scalar(t, tx.as_ref().and_then(|x| l(x.version)), 2);
        leaf[2].scalar(t, tx.as_ref().and_then(|x| x.last_updated.and_then(l)), 2);
        leaf[3].scalar(ad_, ad.as_ref().and_then(|x| s(&x.path)), 2);
        let pv = ad
            .as_ref()
            .map(|x| x.partition_values.clone())
            .unwrap_or_default();
        leaf[4].items(ad_, keys(&pv), 2, false);
        leaf[5].items(ad_, vals(&pv), 2, true);
        leaf[6].scalar(ad_, ad.as_ref().and_then(|x| l(x.size)), 2);
        leaf[7].scalar(ad_, ad.as_ref().and_then(|x| l(x.modification_time)), 2);
        leaf[8].scalar(ad_, ad.as_ref().map(|x| Cell::Bool(x.data_change)), 2);
        let tags = ad.as_ref().map(|x| some(&x.tags)).unwrap_or_default();
        leaf[9].items(ad_, keys(&tags), 2, false);
        leaf[10].items(ad_, vals(&tags), 2, true);
        leaf[11].scalar(r_, r.as_ref().and_then(|x| s(&x.path)), 2);
        leaf[12].scalar(r_, r.as_ref().and_then(|x| l(x.deletion_timestamp)), 2);
        leaf[13].scalar(r_, r.as_ref().map(|x| Cell::Bool(x.data_change)), 2);
        leaf[14].scalar(m_, m.as_ref().and_then(|x| s(&x.id)), 2);
        leaf[15].scalar(m_, m.as_ref().and_then(|x| s(&x.format.provider)), 3);
        let opts = m
            .as_ref()
            .map(|x| some(&x.format.options))
            .unwrap_or_default();
        leaf[16].items(m_, keys(&opts), 3, false);
        leaf[17].items(m_, vals(&opts), 3, true);
        leaf[18].scalar(m_, m.as_ref().and_then(|x| s(&x.schema_string)), 2);
        let cols = m
            .as_ref()
            .map(|x| x.partition_columns.clone())
            .unwrap_or_default();
        leaf[19].items(m_, cols.into_iter().map(Some).collect(), 2, true);
        let conf = m
            .as_ref()
            .map(|x| some(&x.configuration))
            .unwrap_or_default();
        leaf[20].items(m_, keys(&conf), 2, false);
        leaf[21].items(m_, vals(&conf), 2, true);
        leaf[22].scalar(m_, m.as_ref().and_then(|x| x.created_time.and_then(l)), 2);
        let pr = |f: fn(&Protocol) -> u32| p.as_ref().map(|x| Cell::Int(f(x) as i32));
        leaf[23].scalar(p.is_some(), pr(|x| x.min_reader_version), 2);
        leaf[24].scalar(p.is_some(), pr(|x| x.min_writer_version), 2);
    }
    let props = WriterProperties::builder().build();
    let mut w = SerializedFileWriter::new(vec![], schema, Arc::new(props))?;
    let mut g = w.next_row_group()?;
    let mut leaves = leaf.into_iter();
    while let Some(mut col) = g.next_column()? {
        let x = leaves
            .next()
            .context("a checkpoint leaf more than written")?;
        let (d, r) = (Some(&x.defs[..]), Some(&x.reps[..]));
        macro_rules! put {
            ($t:ty, $p:pat => $v:expr) => {{
                let of = |c| if let $p = c { Some($v) } else { None };
                let v: Vec<_> = x.vals.into_iter().filter_map(of).collect();
                col.typed::<$t>().write_batch(&v, d, r)?;
            }};
        }
        use parquet::column::writer::ColumnWriter as W;
        match col.untyped() {
            W::ByteArrayColumnWriter(_) => {
                put!(ByteArrayType, Cell::Str(v) => ByteArray::from(v.into_bytes()))
            }
            W::Int64ColumnWriter(_) => put!(Int64Type, Cell::Long(v) => v),
            W::Int32ColumnWriter(_) => put!(Int32Type, Cell::Int(v) => v),
            _ => put!(BoolType, Cell::Bool(v) => v),
        }
        col.close()?;
    }
    g.close()?;
    Ok(w.into_inner()?)
}

impl Table {
    /// The table a checkpoint of version `v` says (`checkpoint`), its actions applied as one
    /// commit (`apply`'s checks), next to commit `v + 1`; or why it is none.
    pub fn of_checkpoint(bytes: Bytes, v: u64) -> Result<Table> {
        use parquet::file::reader::{FileReader, SerializedFileReader};
        let r = SerializedFileReader::new(bytes)?;
        let mut actions = vec![];
        for row in r.get_row_iter(None)? {
            let a: Action =
                serde_json::from_value(row?.to_json_value()).context("a checkpoint's action")?;
            actions.push(a);
        }
        let mut t = Table::default();
        t.apply(&encode(&actions))?;
        t.next = v + 1;
        Ok(t)
    }
}

/// The name of commit `v` under the table.
fn commit_path(prefix: &Path, v: u64) -> Path {
    prefix
        .clone()
        .join("_delta_log")
        .join(format!("{v:020}.json"))
}

/// The version a name in `_delta_log/` is the commit of (None: not a commit's).
fn version_of(name: &str) -> Option<u64> {
    let v = name.strip_suffix(".json")?;
    (v.len() == 20 && v.bytes().all(|c| c.is_ascii_digit())).then(|| v.parse().ok())?
}

/// One row: the envelope, then the promoted columns (`export.columns`, in order).
#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    pub stream: String,
    pub writer: String,
    pub epoch: u64,
    pub seq: u64,
    pub event_time_us: u64,
    pub accept_ms: u64,
    pub key: Vec<u8>,
    pub payload: Vec<u8>,
    pub cols: Vec<Option<Val>>,
    /// The messages its `Kind::Hashes` columns name (a span's, E5): written to the messages
    /// table, not to its own.
    pub messages: Vec<Message>,
}

/// The ids exported within the window, a stream's each by its accept times and the epochs of
/// the copies kept (the model's `window`; the consumers' `Seen`).
/// Limitation: one entry an accept time an id held, a scan of them all a pass (`sweep`); the
/// consumers' cap (`dedup_max_entries`) if a node exports more ids a window than memory holds
#[derive(Default)]
struct Seen {
    ids: HashMap<(String, u64), Vec<(u64, u64)>>,
}

impl Seen {
    /// Whether an event of `stream` (its log's `epoch`, the stream deleted below `floor`) with
    /// `key`, accepted at `at`, is new within `window`: then it is held. An id held from a log
    /// deleted since is no copy's (a delete forgets the stream's ids). Every accept time of an
    /// id is held, since a pass reads logs out of accept order (the ExportWindow model's
    /// `all_times`), and none is let go here (`at_end`).
    fn admit(
        &mut self,
        stream: &str,
        key: &[u8],
        (epoch, floor): (u64, u64),
        at: u64,
        w: u64,
    ) -> bool {
        let k = (stream.to_string(), crate::proto::id_digest(key));
        let held = self.ids.entry(k).or_default();
        if held.iter().any(|&(t, e)| e >= floor && t.abs_diff(at) < w) {
            return false;
        }
        held.push((at, epoch));
        true
    }

    /// Lets go of the ids held from a window before `bound`, the start of a pass that read
    /// every log to what was durable then: whatever is read after it was accepted at or after
    /// it (the ExportWindow model's `at_end` and `from_start`).
    /// Limitation: an append stamped before the start whose WAL write is after `Wal::sync`'s is
    /// read with its accept time a little before it: a copy at the window's very edge
    fn sweep(&mut self, bound: u64, w: u64) {
        self.ids.retain(|_, held| {
            held.retain(|&(t, _)| t.saturating_add(w) > bound);
            !held.is_empty()
        });
    }
}

/// Counted since the node started.
#[derive(Default)]
pub struct Stats {
    pub rows: AtomicU64,
    pub files: AtomicU64,
    pub commits: AtomicU64,
    /// Sequences of a `tier: false` class that retention trimmed before the export read them.
    pub skipped: AtomicU64,
    /// Keyed events skipped as a copy of an id exported within the window.
    pub late_copies: AtomicU64,
    pub removed: AtomicU64,
    pub failures: AtomicU64,
    /// Batches with no accept time on record, taken at their newest event's.
    pub untimed: AtomicU64,
    /// Compactions committed (a partition's small files merged into one).
    pub compactions: AtomicU64,
    pub checkpoints: AtomicU64,
}

/// A test's faults.
#[derive(Default)]
pub struct Faults {
    /// The next commit fails after its files are put: they are orphans.
    pub fail_commit: bool,
    /// The next compaction fails after its merged file is put: an orphan, its files live.
    pub fail_compact: bool,
    /// The next this many compactions find a delete came since they read their files
    /// (`Exporter::merge`).
    pub overtaken: u32,
}

/// What is read and not yet committed, and where each log stands.
#[derive(Default)]
struct State {
    /// The table's root (`Exporter::prefix_of` its scope).
    prefix: Path,
    table: Option<Table>,
    seen: Seen,
    rows: BTreeMap<Part, Vec<Row>>,
    bytes: u64,
    /// When the oldest row waiting was read (ms).
    since: Option<u64>,
    /// The key partitions opened for the next commit (`max_open_partitions`).
    open: usize,
    /// Where each log read reads next, and its watermark once what is read commits.
    read: HashMap<LogId, (u64, u64)>,
    /// The messages table's root and the table, with two tables a scope (`Exporter::two`).
    #[cfg(feature = "agents")]
    mprefix: Path,
    #[cfg(feature = "agents")]
    mtable: Option<Table>,
    /// The hashes of each messages file read, by its partition, with when the partition was
    /// last written: the messages a partition holds (`Exporter::known`).
    /// Limitation: 16 B a distinct message of each partition written within a day; one let go
    /// (unwritten for a day) is read again from its files when next written to
    #[cfg(feature = "agents")]
    known: BTreeMap<Part, (u64, HashMap<String, std::collections::HashSet<u128>>)>,
    #[cfg(feature = "agents")]
    readers: HashMap<String, crate::extents::Readers>,
}

/// A cluster's answer of where a stream goes from this node (`Exporter::route`): its table's
/// scope, and whether its tenant is deleted (the table then emptied: `Exporter::floor`).
pub type Route = Box<dyn Fn(&str) -> Option<(String, bool)> + Send + Sync>;

pub struct Exporter {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    cfg: ExportConfig,
    deadline: Duration,
    pub interval: Duration,
    /// Each table's: a scope's (a tenant's, under `<url>/<tenant>`; the others', `_`, at
    /// `<url>` itself).
    state: tokio::sync::Mutex<BTreeMap<String, State>>,
    /// The node's upload limit (`obj::Uploads`, the object store's), which its PUTs wait for.
    pub uploads: Option<Arc<crate::obj::Uploads>>,
    /// The table a stream goes to from this node now, by scope (`_`: the root's), or None: a
    /// cluster's (`crates/cluster`) says a tenant's scope, and None where this node is not the
    /// stream's archiver, the first of its list with a fresh heartbeat (the ExportTakeover
    /// model's `lease`); unset (a node alone), every stream to the root table.
    pub route: std::sync::OnceLock<Route>,
    /// Logs appended to since a pass read them.
    pub dirty: crate::tier::Dirty,
    pub stats: Stats,
    pub faults: parking_lot::Mutex<Faults>,
}

impl Bucket for Exporter {
    fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    async fn call<T: Send>(
        &self,
        _what: &str,
        f: impl Future<Output = object_store::Result<T>> + Send,
    ) -> object_store::Result<T> {
        crate::obj::bounded(&crate::obj::BACKGROUND, self.deadline, f).await
    }

    fn uploads(&self) -> Option<&crate::obj::Uploads> {
        self.uploads.as_deref()
    }
}

/// About what one read of a log asks for.
const READ_BYTES: usize = 8 << 20;

#[cfg(feature = "agents")]
const DAY_MS: u64 = 86_400_000;

impl Exporter {
    pub fn open(cfg: &ExportConfig) -> Result<Exporter> {
        let mut cfg = cfg.clone();
        cfg.preset()?;
        cfg.check()?;
        let (store, prefix) = crate::obj::open_store(&cfg.url, &cfg.options)?;
        Ok(Exporter {
            store,
            prefix,
            deadline: Duration::from_millis(cfg.timeout_ms),
            interval: Duration::from_millis(cfg.interval_ms.max(1)),
            cfg: cfg.clone(),
            state: Default::default(),
            uploads: None,
            route: Default::default(),
            dirty: Default::default(),
            stats: Default::default(),
            faults: Default::default(),
        })
    }

    /// One pass (the Export model's Read, Put, Send): the table read first if it is not yet
    /// (`open`, `rebuild`), what the export classes' logs hold durable past where each stands,
    /// and, once enough waits or a file is to be removed, a commit (`commit`). `now`: ms.
    /// A pass that fails forgets what it read (the model's Crash, of the exporter alone): the
    /// next reads the table and the logs again from its watermarks. It is counted.
    pub async fn pass(&self, node: &LocalNode, now: u64) -> Result<()> {
        let r = self.pass_all(node, now).await;
        if r.is_err() {
            self.stats.failures.fetch_add(1, Relaxed);
        }
        r
    }

    async fn pass_all(&self, node: &LocalNode, now: u64) -> Result<()> {
        let mut states = self.state.lock().await;
        // (a table not loaded (the node's start, a failed pass): every export log the node
        // holds is noted, so what was read and lost, and the tail of a stream it takes over
        // later, is read from the table's watermark: the ExportShared model's `note_held`)
        if states.is_empty() || states.values().any(|s| s.table.is_none()) {
            for f in node.store.frontiers(None) {
                if node.class(&f.log.stream).is_some_and(|c| c.1.export) {
                    self.dirty.note(&f.log);
                }
            }
        }
        let noted = self.dirty.noted();
        let synced = node.wal.sync().await?;
        let mut logs: std::collections::BTreeSet<LogId> = noted.1.keys().cloned().collect();
        logs.extend(states.values().flat_map(|s| s.read.keys().cloned()));
        let mut scopes: BTreeMap<String, std::collections::BTreeSet<LogId>> = (states.keys())
            .map(|k| (k.clone(), Default::default()))
            .collect();
        // (a node alone's one table, made at its first pass; a cluster's, once a stream goes
        // to each)
        if states.is_empty() && self.route.get().is_none() {
            scopes.insert("_".into(), Default::default());
        }
        let mut done = std::collections::BTreeSet::new();
        for log in logs {
            match self.scope(node, &log) {
                Some(scope) => _ = scopes.entry(scope).or_default().insert(log),
                // (an export class's log of a stream another node exports waits noted, read
                // once this node does: a takeover, the ExportShared model's `keep_noted`)
                None if node.class(&log.stream).is_some_and(|c| c.1.export) => {}
                None => _ = done.insert(log),
            }
        }
        let mut failed = None;
        for (scope, mut logs) in scopes {
            let st = (states.entry(scope.clone())).or_insert_with(|| self.state_of(&scope));
            match (self.pass_inner(node, now, st, &mut logs, synced)).await {
                Ok(()) => done.extend(logs),
                // (its logs wait, the lag of their table growing)
                Err(e) => {
                    *st = self.state_of(&scope);
                    failed.get_or_insert(e);
                }
            }
        }
        self.dirty.settle(&done, &noted);
        failed.map_or(Ok(()), Err)
    }

    /// The table this node reads `log` for now: an export class's, of a stream it exports.
    fn scope(&self, node: &LocalNode, log: &LogId) -> Option<String> {
        node.class(&log.stream).filter(|c| c.1.export)?;
        match self.route.get() {
            Some(route) => route(&log.stream).map(|r| r.0),
            None => Some("_".into()),
        }
    }

    /// The epoch `stream` is deleted below: the node's delete floor, or every epoch where its
    /// tenant is deleted (`Route`'s answer), so its table is emptied and nothing more of it is
    /// written (the model's `deletes`: a tenant delete is its every stream's floor).
    fn floor(&self, node: &LocalNode, stream: &str) -> u64 {
        let gone = (self.route.get()).is_some_and(|r| r(stream).is_some_and(|r| r.1));
        if gone {
            u64::MAX
        } else {
            node.store.floor(stream)
        }
    }

    /// A scope's table: a node alone's at `<url>`; a cluster's each under it, a tenant's at
    /// `<url>/<tenant>` and the others' at `<url>/_`, none inside another.
    fn prefix_of(&self, scope: &str) -> Path {
        match self.route.get() {
            None => self.prefix.clone(),
            Some(_) => self.prefix.clone().join(scope),
        }
    }

    /// Whether a scope is two tables (E5): `<scope>/spans`, and `<scope>/messages` holding
    /// each message its spans name once a topic and day.
    fn two(&self) -> bool {
        #[cfg(feature = "agents")]
        if self.cfg.kind == ExportKind::OtelTraces {
            return true;
        }
        false
    }

    /// A scope's state before its tables are read: where they are.
    fn state_of(&self, scope: &str) -> State {
        let base = self.prefix_of(scope);
        #[cfg(feature = "agents")]
        if self.two() {
            return State {
                prefix: base.clone().join("spans"),
                mprefix: base.join("messages"),
                ..Default::default()
            };
        }
        State {
            prefix: base,
            ..Default::default()
        }
    }

    async fn pass_inner(
        &self,
        node: &LocalNode,
        now: u64,
        st: &mut State,
        logs: &mut std::collections::BTreeSet<LogId>,
        synced: icecore_storage::Lsn,
    ) -> Result<()> {
        // (an E4 table where E5's two go, `<scope>/_delta_log`: refused, as its VACUUM would
        // delete them; review of an earlier change)
        #[cfg(feature = "agents")]
        if self.two() && st.table.is_none() {
            let parts: Vec<_> = st.prefix.parts().collect();
            let base = Path::from_iter(parts[..parts.len().saturating_sub(1)].iter().cloned());
            let old = self.list_objects(&base.clone().join("_delta_log")).await?;
            ensure!(
                old.is_empty(),
                "the export table at {base} is an otel_traces table made before E5: E5 writes \
                 <scope>/spans and <scope>/messages, inside it, where its VACUUM would delete \
                 them, so export to a new url"
            );
        }
        if st.table.is_none() {
            let table = self.replay(&st.prefix, false).await?;
            self.rebuild(node, &table, st).await?;
            st.table = Some(table);
        }
        #[cfg(feature = "agents")]
        if self.two() && st.mtable.is_none() {
            st.mtable = Some(self.replay(&st.mprefix, true).await?);
        }
        logs.extend(st.read.keys().cloned());
        for log in logs.iter() {
            tokio::task::yield_now().await;
            // (what is read reached `target_file_bytes`: committed before the log is read
            // on, so a backlog is never in memory whole)
            while !self.read_log(node, log, synced, now, st).await? {
                self.commit(node, st, vec![], now).await?;
            }
        }
        if let Some(w) = self.window(node) {
            st.seen.sweep(now, w);
        }
        let table = st.table.as_ref().context("no table")?;
        let removes = self.follow(node, table, now);
        // (the messages table's own removes commit too, though no span came: an idle scope's
        // messages go once expired; review of an earlier change)
        #[cfg(feature = "agents")]
        let mremoves = (st.mtable.as_ref()).is_some_and(|t| !self.follow(node, t, now).is_empty());
        #[cfg(not(feature = "agents"))]
        let mremoves = false;
        // (rows wait: a watermark past skipped or copied sequences alone waits for the next file)
        let due = st.since.is_some_and(|t| {
            st.bytes >= self.cfg.target_file_bytes || now.saturating_sub(t) >= self.cfg.max_delay_ms
        });
        if !removes.is_empty() || mremoves || due {
            self.commit(node, st, removes, now).await?;
        }
        self.compact(node, st, false, now).await?;
        self.purge(&st.prefix, st.table.as_mut(), now).await?;
        #[cfg(feature = "agents")]
        if st.mtable.is_some() {
            self.compact(node, st, true, now).await?;
            st.known.retain(|_, (t, _)| t.saturating_add(DAY_MS) > now);
            self.purge(&st.mprefix, st.mtable.as_mut(), now).await?;
        }
        Ok(())
    }

    /// The table as its log says (`Table::apply`, every commit in order); one with none is made
    /// (protocol and metaData, `PutMode::Create`): the export's, or (`messages`) the messages
    /// table beside it.
    async fn replay(&self, prefix: &Path, messages: bool) -> Result<Table> {
        let (schema, layout) = self.shape(messages);
        let mut table = self.read_log_table(prefix).await?;
        if table.next == 0 {
            let first = [
                Action {
                    protocol: Some(Protocol {
                        min_reader_version: 1,
                        min_writer_version: 2,
                    }),
                    ..Default::default()
                },
                Action {
                    meta: Some(Meta {
                        id: format!("{:032x}", rand::random::<u128>()),
                        format: Format {
                            provider: "parquet".into(),
                            options: BTreeMap::new(),
                        },
                        schema_string: schema.clone(),
                        partition_columns: layout.columns(),
                        configuration: BTreeMap::new(),
                        created_time: Some(crate::store::now_ms()),
                    }),
                    ..Default::default()
                },
            ];
            let bytes = encode(&first);
            self.put_object(
                &commit_path(prefix, 0),
                bytes.clone().into(),
                PutMode::Create,
            )
            .await?;
            table.apply(&bytes)?;
        }
        #[cfg(feature = "agents")]
        if messages {
            ensure!(
                table.layout == Some(layout) && table.schema == Some(schema),
                "the Delta table at {prefix} is no messages table this node writes"
            );
            return Ok(table);
        }
        self.cfg.fits(&table)?;
        Ok(table)
    }

    /// The object at `rel` under the table, its Hive escapes as they are (a `join` would escape
    /// their `%` again).
    /// Limitation: a file store (`file://`) takes an escape in a name as the byte it stands for,
    /// so a stream named with `/` or another escaped byte nests its directory there; an object
    /// store names it as it is
    fn at(prefix: &Path, rel: &str) -> Result<Path> {
        Ok(Path::parse(format!("{prefix}/{rel}"))?)
    }

    fn window(&self, node: &LocalNode) -> Option<u64> {
        self.cfg.dedup_window_ms.or(node.cfg.dedup_window_ms)
    }

    /// The model's `rebuild`: the ids of the files in the window (by their newest accept time,
    /// within the window of the table's newest), from their `stream`, `epoch`, `key` and
    /// `accept_ms` columns, held before anything is read.
    async fn rebuild(&self, node: &LocalNode, table: &Table, st: &mut State) -> Result<()> {
        let Some(w) = self.window(node) else {
            return Ok(());
        };
        let newest = table
            .files
            .values()
            .map(|f| f.max_accept_ms)
            .max()
            .unwrap_or(0);
        for (path, f) in &table.files {
            if f.max_accept_ms.saturating_add(w) < newest {
                continue;
            }
            for r in self.read_file(&st.prefix, path, f.size).await? {
                let floor = self.floor(node, &r.stream);
                if !r.key.is_empty() {
                    st.seen
                        .admit(&r.stream, &r.key, (r.epoch, floor), r.accept_ms, w);
                }
            }
        }
        Ok(())
    }

    /// The rows of the file an `add` names (its path, a URI).
    async fn read_file(&self, prefix: &Path, path: &str, size: u64) -> Result<Vec<Row>> {
        let at = Self::at(prefix, &un_uri(path).map_err(anyhow::Error::msg)?)?;
        let (_, bytes) = (self.get_object(&at, size).await?)
            .with_context(|| format!("{path}: a file of the table not in the store"))?;
        rows_of(bytes)
    }

    /// The batches of `log` past where it stands, below `synced`, read into what waits: from
    /// the node's disk, from `PCAP` where a tier class's left it, or (`tier: false`) counted as
    /// skipped. Each event of a log not deleted, and not a copy within the window, is a row.
    /// False: it stopped once what waits reached `target_file_bytes`, its end not read.
    async fn read_log(
        &self,
        node: &LocalNode,
        log: &LogId,
        synced: icecore_storage::Lsn,
        now: u64,
        st: &mut State,
    ) -> Result<bool> {
        let wm = || {
            let t = st.table.as_ref().and_then(|t| t.txns.get(&app_id(log)));
            t.copied().unwrap_or(0)
        };
        let (mut at, mut mark) = st.read.get(log).copied().unwrap_or_else(|| (wm(), wm()));
        let class = node.class(&log.stream).map(|c| c.1).unwrap_or_default();
        let mut full = false;
        while !full {
            let (local, floor) = node.store.begins(log);
            let floor = floor.max(self.floor(node, &log.stream));
            let mut got: Vec<(u64, Batch)> = vec![];
            // (behind local retention: a tier class's from `PCAP`, else skipped; a tier log
            // that left the disk whole says so by `trimmed` alone, its start then unknown here)
            if at < local || (class.tier && node.store.trimmed(log, at)) {
                let cold = match (class.tier, node.uploader.as_ref()) {
                    (true, Some(u)) => u.read_cold(node, log, at, &crate::obj::BACKGROUND).await?,
                    _ => None,
                };
                match cold {
                    Some(chunk) => {
                        for b in chunk.parsed()? {
                            got.push((self.accept_of(&b, None), b));
                        }
                    }
                    // (behind where the log begins here, skipped and counted; at or past it,
                    // nothing anywhere: none read, and the loop ends below)
                    None => {
                        if local > at {
                            self.stats.skipped.fetch_add(local - at, Relaxed);
                            (at, mark) = (local, local);
                            continue;
                        }
                    }
                }
            } else {
                let read = node.log_batches_shared(log, at, READ_BYTES, synced);
                for (bytes, lsn) in read.map_err(anyhow::Error::msg)? {
                    let b = Batch::parse(bytes)?;
                    got.push((self.accept_of(&b, node.store.time_at(lsn)), b));
                }
            }
            got.retain(|(_, b)| b.end_seq() > at);
            if got.is_empty() {
                break;
            }
            for (accept, b) in got {
                // (a log its stream is deleted below: no rows)
                let rows = (log.epoch >= floor)
                    .then(|| self.rows_of(node, &b, at, accept, floor, now, st));
                let back = rows.transpose()?.flatten();
                // (read again from `back` (a trace-codec chain's root), or what waits is full)
                at = back.unwrap_or(b.end_seq());
                if back.is_some() || st.bytes >= self.cfg.target_file_bytes {
                    full = back.is_none();
                    break;
                }
            }
            mark = at;
            // (a log read decoded commits where its reader resumes: never inside an event)
            #[cfg(feature = "agents")]
            if let Some(r) = st.readers.get(&log.stream).and_then(|r| r.resume(log)) {
                mark = r.min(at);
            }
        }
        st.read.insert(log.clone(), (at, mark));
        Ok(!full)
    }

    /// The root table's state (scope `_`), as a test reads it after a pass.
    #[cfg(test)]
    async fn root(&self) -> tokio::sync::MappedMutexGuard<'_, State> {
        tokio::sync::MutexGuard::map(self.state.lock().await, |m| {
            m.entry("_".into()).or_default()
        })
    }

    /// An `otel_traces` file's rows by conversation and start (its partition is one
    /// service's), so a conversation's spans are together: a query of one reads a run of
    /// them, and its pages compress as one.
    #[cfg(feature = "agents")]
    fn sorted(&self, mut rows: Vec<Row>) -> Vec<Row> {
        let col = |n: &str| self.cfg.columns.iter().position(|c| c.name == n);
        if let (true, Some(c), Some(t)) = (
            self.two(),
            col("conversation_id"),
            col("start_time_unix_nano"),
        ) {
            rows.sort_by_key(|r| {
                let conv = match &r.cols[c] {
                    Some(Val::Str(s)) => Some(s.clone()),
                    _ => None,
                };
                (conv, r.cols[t].clone().and_then(Val::long))
            });
        }
        rows
    }

    /// A span's messages taken out of it (E5): each its `Kind::Hashes` column names, with when
    /// it was first seen (the span's start, a log record's time) and its conversation, go to
    /// the messages table; its payload keeps what no column holds.
    #[cfg(feature = "agents")]
    fn split(&self, r: &mut Row, doc: Option<&serde_json::Value>) {
        let cols = &self.cfg.columns;
        let val = |n: &str| {
            cols.iter()
                .position(|c| c.name == n)
                .and_then(|i| r.cols[i].clone())
        };
        let at = val("start_time_unix_nano").or_else(|| val("time_unix_nano"));
        let seen = at.and_then(Val::long).unwrap_or(0);
        let conv =
            val("conversation_id").and_then(|v| if let Val::Str(s) = v { Some(s) } else { None });
        for c in cols.iter().filter(|c| c.kind == Kind::Hashes) {
            let Some(v) = c.from.take(&r.key, doc) else {
                continue;
            };
            for mut m in messages(&v) {
                (m.first_seen_ns, m.conversation_id) = (seen, conv.clone());
                r.messages.push(m);
            }
        }
        // (a member any column takes from: `/a` or `/a/...`, or a GenAI field by its name)
        fn top(c: &Column) -> Option<&str> {
            if let Source::Json(p) = &c.from {
                p.strip_prefix('/')?.split('/').next()
            } else {
                None
            }
        }
        fn field(c: &Column) -> Option<&'static str> {
            if let Source::Otlp(a) = &c.from {
                OTLP_FIELDS.iter().find(|x| x.0 == a).map(|x| x.1)
            } else {
                None
            }
        }
        let taken = |k: &str| {
            cols.iter()
                .any(|c| top(c) == Some(k) || field(c) == Some(k))
        };
        if let Some(serde_json::Value::Object(o)) = doc {
            let rest: serde_json::Map<_, _> = o
                .iter()
                .filter(|(k, _)| !taken(k))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            r.payload = serde_json::Value::Object(rest).to_string().into_bytes();
        }
    }

    /// When batch `b` was accepted: as the store (`t`) or the batch says, else (none on
    /// record: a `PCAP` chunk from before the node kept them) its newest event's time, counted.
    fn accept_of(&self, b: &Batch, t: Option<u64>) -> u64 {
        t.or(b.accept_ms).unwrap_or_else(|| {
            self.stats.untimed.fetch_add(1, Relaxed);
            b.events()
                .map(|e| e.event_time_us / 1000)
                .max()
                .unwrap_or(0)
        })
    }

    /// Batch `b`'s events at or past `at` as rows of what waits. `Some(seq)`: the log is read
    /// again from `seq`, and the rest of the batch is not read.
    #[allow(clippy::too_many_arguments)]
    fn rows_of(
        &self,
        node: &LocalNode,
        b: &Batch,
        at: u64,
        accept: u64,
        floor: u64,
        now: u64,
        st: &mut State,
    ) -> Result<Option<u64>> {
        let log = &b.id.log;
        let mut rows: Vec<Row> = vec![];
        // (a trace-codec log's events decoded: its reader goes back to its chain's root for
        // one it starts inside, and resumes there, `Readers::resume`. A log is one when its
        // class says so, or its events do: the gateway stores every event it writes encoded,
        // whatever the class says)
        #[cfg(feature = "agents")]
        if node.class(&log.stream).is_some_and(|c| c.1.extents)
            || (st.readers.get(&log.stream)).is_some_and(|r| r.resume(log).is_some())
            || b.events()
                .find(|e| e.seq >= at)
                .is_some_and(|e| encoded(&e.payload))
        {
            let r = st.readers.entry(log.stream.clone()).or_default();
            let (mut out, mut room) = (vec![], usize::MAX);
            let events = b.events().filter(|e| e.seq >= at);
            if let Some(back) = r.batch(log, events, &mut out, &mut room) {
                return Ok(Some(back));
            }
            if let Some(e) = r.take_error() {
                tracing::warn!("export: {e:#}");
            }
            for e in out {
                let (t, p) = (e.event_time_us, e.payload.to_vec());
                rows.push(row(log, e.seq, t, accept, vec![], p));
            }
            self.hold(rows, now, st);
            return Ok(None);
        }
        let w = self.window(node);
        // (a batch that starts before `at`: its events from `at` on)
        for (seq, t, key, payload) in b.keyed()?.into_iter().filter(|e| e.0 >= at) {
            if let Some(w) = w.filter(|_| !key.is_empty())
                && !(st.seen).admit(&log.stream, &key, (log.epoch, floor), accept, w)
            {
                self.stats.late_copies.fetch_add(1, Relaxed);
                continue;
            }
            rows.push(row(log, seq, t, accept, key, payload.to_vec()));
        }
        self.hold(rows, now, st);
        Ok(None)
    }

    /// `rows` waiting for their files, each with its promoted columns, in its partition: its
    /// key's value, its event time's day and hour (its accept time where it has none); the
    /// model's `cap` and `overflow`: one that would open a partition past `max_open_partitions`
    /// this commit goes to `_other` (keyed) of the day and hour it was accepted.
    fn hold(&self, rows: Vec<Row>, now: u64, st: &mut State) {
        // (every source but the dedup key reads the payload as JSON)
        let json = |s: &Source| !matches!(s, Source::DedupKey);
        let parse = self.cfg.columns.iter().any(|c| json(&c.from))
            || self.cfg.key.as_ref().is_some_and(|k| json(&k.from));
        for mut r in rows {
            let doc: Option<serde_json::Value> = parse
                .then(|| serde_json::from_slice(&r.payload).ok())
                .flatten();
            r.cols = (self.cfg.columns.iter())
                .map(|c| c.kind.of(&c.from.take(&r.key, doc.as_ref())?))
                .collect();
            #[cfg(feature = "agents")]
            if self.two() {
                self.split(&mut r, doc.as_ref());
            }
            let us = if r.event_time_us > 0 {
                r.event_time_us
            } else {
                r.accept_ms * 1000
            };
            let (dt, hr) = day_hour(us);
            let mut part = Part {
                topic: r.stream.clone(),
                key: (self.cfg.key.as_ref())
                    .map(|k| (k.name.clone(), k.value(&r.key, doc.as_ref()))),
                dt,
                hr: self.cfg.hour.then_some(hr),
            };
            // (a day and hour are a client's event time's: they count as a key's values do, and
            // past the cap go to the day and hour the event was accepted)
            if !st.rows.contains_key(&part) {
                match st.open < self.cfg.max_open_partitions {
                    true => st.open += 1,
                    false => {
                        if let Some((_, v)) = part.key.as_mut() {
                            *v = Some(OTHER.into());
                        }
                        let (dt, hr) = day_hour(r.accept_ms * 1000);
                        (part.dt, part.hr) = (dt, self.cfg.hour.then_some(hr));
                    }
                }
            }
            let held: usize = r.messages.iter().map(|m| m.content.len() + 64).sum();
            st.bytes += (r.payload.len() + r.key.len() + 64 + held) as u64;
            st.since.get_or_insert(now);
            st.rows.entry(part).or_default().push(r);
        }
    }

    /// The model's `deletes`, `expire` and `file_level`: the live files whose rows are all of
    /// logs their stream is deleted below, or whose newest row is past its class's
    /// `remote_retention_ms`.
    fn follow(&self, node: &LocalNode, table: &Table, now: u64) -> Vec<String> {
        let mut out = vec![];
        for (path, f) in &table.files {
            let deleted = self.floor(node, &f.topic) > f.max_epoch;
            let keep = node.class(&f.topic).and_then(|c| c.1.remote_retention_ms);
            let expired = keep.is_some_and(|k| f.max_accept_ms.saturating_add(k) < now);
            if deleted || expired {
                out.push(path.clone());
            }
        }
        out
    }

    /// What waits written, a file a partition, and committed with `removes` and the logs'
    /// watermarks in one version (`atomic`), `PutMode::Create` (`create`): refused, another
    /// writer took the version, and this one reads the versions it missed and commits at the
    /// next (`catch_up`, the ExportShared model's `rebase`). Rows of a log deleted since they
    /// were read, or past retention, are not written (`drop_deleted`, `expire`).
    async fn commit(
        &self,
        node: &LocalNode,
        st: &mut State,
        removes: Vec<String>,
        now: u64,
    ) -> Result<()> {
        let v = st.table.as_ref().context("no table")?.next;
        let mut parts = vec![];
        for (part, rows) in std::mem::take(&mut st.rows) {
            let keep = node
                .class(&part.topic)
                .and_then(|c| c.1.remote_retention_ms);
            let floor = self.floor(node, &part.topic);
            let rows: Vec<Row> = (rows.into_iter())
                .filter(|r| r.epoch >= floor)
                .filter(|r| keep.is_none_or(|k| r.accept_ms.saturating_add(k) >= now))
                .collect();
            parts.push((part, rows));
        }
        // (the messages a span names are committed before it: the ExportCompact model's
        // `msg_first`)
        #[cfg(feature = "agents")]
        let topics: std::collections::BTreeSet<String> =
            parts.iter().map(|(p, _)| p.topic.clone()).collect();
        #[cfg(feature = "agents")]
        if st.mtable.is_some() {
            self.commit_messages(node, st, &parts, &removes, now)
                .await?;
        }
        let mut adds = vec![];
        for (n, (part, rows)) in parts.into_iter().enumerate() {
            let (Some(min), Some(max)) = (
                rows.iter().map(|r| r.event_time_us).min(),
                rows.iter().map(|r| r.event_time_us).max(),
            ) else {
                continue;
            };
            #[cfg(feature = "agents")]
            let rows = self.sorted(rows);
            let bytes = write_rows(&rows, &self.cfg.columns, if self.two() { 9 } else { 1 })?;
            // (the model's `unique_names`: a name of its own, so a commit of an earlier attempt
            // at this version that lands late names the file it put, not this one)
            let r = rand::random::<u64>();
            let name = format!(
                "{}/{min}-{max}-{}-{v}_{n}-{r:016x}.parquet",
                part.dir(),
                node.cfg.id
            );
            let size = bytes.len() as u64;
            self.put_object(&Self::at(&st.prefix, &name)?, bytes.into(), PutMode::Create)
                .await?;
            let tags = BTreeMap::from([
                (
                    "maxAcceptMs".into(),
                    rows.iter()
                        .map(|r| r.accept_ms)
                        .max()
                        .unwrap_or(0)
                        .to_string(),
                ),
                (
                    "maxEpoch".into(),
                    rows.iter().map(|r| r.epoch).max().unwrap_or(0).to_string(),
                ),
            ]);
            self.stats.rows.fetch_add(rows.len() as u64, Relaxed);
            self.stats.files.fetch_add(1, Relaxed);
            adds.push(Action {
                add: Some(Add {
                    path: uri(&name),
                    partition_values: part.values(),
                    size,
                    modification_time: now,
                    data_change: true,
                    tags,
                }),
                ..Default::default()
            });
        }
        (st.bytes, st.since, st.open) = (0, None, 0);
        // (the messages these spans name were chosen against the messages table: none another
        // writer removed since, the ExportCompact model's `recheck`; review of an earlier change)
        #[cfg(feature = "agents")]
        if st.mtable.is_some() && !adds.is_empty() {
            self.messages_moved(st, &topics, false).await?;
        }
        let (bytes, removed) = loop {
            let table = st.table.as_ref().context("no table")?;
            let mut actions = adds.clone();
            // (a file another writer removed meanwhile is removed once)
            let live = removes.iter().filter(|p| table.files.contains_key(*p));
            let removed = live.clone().count();
            for path in live {
                actions.push(Action {
                    remove: Some(Remove {
                        path: path.clone(),
                        deletion_timestamp: now,
                        data_change: true,
                    }),
                    ..Default::default()
                });
            }
            for (log, &(_, mark)) in &st.read {
                if table.txns.get(&app_id(log)).copied().unwrap_or(0) != mark {
                    actions.push(Action {
                        txn: Some(Txn {
                            app_id: app_id(log),
                            version: mark,
                            last_updated: Some(now),
                        }),
                        ..Default::default()
                    });
                }
            }
            if actions.is_empty() {
                return Ok(());
            }
            let bytes = encode(&actions);
            ensure!(
                !std::mem::take(&mut self.faults.lock().fail_commit),
                "a test's fault: no commit"
            );
            let at = commit_path(&st.prefix, table.next);
            match (self.put_object(&at, bytes.clone().into(), PutMode::Create)).await {
                Ok(()) => break (bytes, removed),
                // (another writer took the version: what it committed is read, and this commit
                // goes at the next)
                Err(object_store::Error::AlreadyExists { .. }) => self.catch_up(st, true).await?,
                // (a commit whose answer did not come may have landed: the table read again says)
                Err(e) => return Err(e.into()),
            }
        };
        st.table.as_mut().context("no table")?.apply(&bytes)?;
        self.stats.commits.fetch_add(1, Relaxed);
        self.stats.removed.fetch_add(removed as u64, Relaxed);
        self.checkpointed(&st.prefix, st.table.as_ref(), now)
            .await?;
        // (a log read to its watermark is read next from the table's)
        st.read.retain(|_, r| r.0 != r.1);
        Ok(())
    }

    /// The versions other writers committed past this node's table, applied (the ExportShared
    /// model's `rebase`). Refused if one moved the watermark of a log this node read
    /// (`txn_check`: another node exported it meanwhile, a takeover): what was read goes
    /// (`pass`), and the table is read again with the logs from their watermarks there.
    /// `need`: a version was refused, so at least one is there to read.
    async fn catch_up(&self, st: &mut State, need: bool) -> Result<()> {
        let table = st.table.as_mut().context("no table")?;
        let before = table.txns.clone();
        self.missed(&st.prefix, table, need).await?;
        for log in st.read.keys() {
            let id = app_id(log);
            ensure!(
                table.txns.get(&id) == before.get(&id),
                "export: {log:?} was committed by another node since this one read it; the \
                 table is read again"
            );
        }
        Ok(())
    }

    /// The versions other writers committed past `table`, applied; `need`: one is there.
    async fn missed(&self, prefix: &Path, table: &mut Table, need: bool) -> Result<()> {
        let was = table.next;
        while let Some((_, bytes)) =
            (self.get_object(&commit_path(prefix, table.next), 1 << 30)).await?
        {
            table.apply(&bytes)?;
        }
        ensure!(
            !need || table.next > was,
            "export: version {was} is taken, and not there to read"
        );
        Ok(())
    }

    #[cfg(feature = "agents")]
    /// The messages table's versions other writers committed, applied, refused if one touched
    /// a partition of `topics` (the ExportCompact model's `topic_check`, and before a spans
    /// commit its `recheck`): what the pass chose against it may have gone, so the pass goes.
    async fn messages_moved(
        &self,
        st: &mut State,
        topics: &std::collections::BTreeSet<String>,
        need: bool,
    ) -> Result<()> {
        let table = st.mtable.as_mut().context("no table")?;
        let before: std::collections::BTreeSet<String> = table.files.keys().cloned().collect();
        self.missed(&st.mprefix, table, need).await?;
        let after = table.files.keys().cloned().collect();
        for p in before.symmetric_difference(&after) {
            let part = Part::of_path(p, &MESSAGES_LAYOUT).map_err(anyhow::Error::msg)?;
            ensure!(
                !topics.contains(&part.topic),
                "export: messages of {} were committed by another node since this one read \
                 them; the tables are read again",
                part.topic
            );
        }
        Ok(())
    }

    #[cfg(feature = "agents")]
    /// What the messages files `removes` takes hold that the live spans of their partition
    /// that survive (not in `spans_removes`, of a log at or past the floor, within retention)
    /// still name, by partition, with the newest accept time and epoch of those spans: written
    /// again by the commit that removes them (the ExportCompact model's `carry`; review of
    /// an earlier change: a delete below some spans of a stream only, or a file expiring before a later span
    /// of its day, left a hash naming nothing).
    async fn carried(
        &self,
        node: &LocalNode,
        st: &State,
        removes: &[String],
        spans_removes: &[String],
        now: u64,
    ) -> Result<BTreeMap<Part, (Vec<Message>, u64, u64)>> {
        let (mt, table) = (st.mtable.as_ref(), st.table.as_ref());
        let (mt, table) = (mt.context("no table")?, table.context("no table")?);
        let mut gone: BTreeMap<Part, Vec<(String, u64)>> = BTreeMap::new();
        for p in removes {
            if let Some(f) = mt.files.get(p) {
                let part = Part::of_path(p, &MESSAGES_LAYOUT).map_err(anyhow::Error::msg)?;
                gone.entry(part).or_default().push((p.clone(), f.size));
            }
        }
        let cols: Vec<usize> = (self.cfg.columns.iter().enumerate())
            .filter(|(_, c)| c.kind == Kind::Hashes)
            .map(|(i, _)| i)
            .collect();
        let layout = self.cfg.layout();
        let mut out = BTreeMap::new();
        for (mp, files) in gone {
            let floor = self.floor(node, &mp.topic);
            let keep = node.class(&mp.topic).and_then(|c| c.1.remote_retention_ms);
            let (mut named, mut accept, mut epoch) = (std::collections::HashSet::new(), 0, 0);
            for (path, f) in table
                .files
                .iter()
                .filter(|(p, _)| !spans_removes.contains(p))
            {
                let part = Part::of_path(path, &layout).map_err(anyhow::Error::msg)?;
                if part.topic != mp.topic || part.dt != mp.dt {
                    continue;
                }
                for r in self.read_file(&st.prefix, path, f.size).await? {
                    let live = keep.is_none_or(|k| r.accept_ms.saturating_add(k) >= now);
                    if r.epoch < floor || !live {
                        continue;
                    }
                    (accept, epoch) = (accept.max(r.accept_ms), epoch.max(r.epoch));
                    for &i in &cols {
                        if let Some(Val::List(l)) = &r.cols[i] {
                            for h in l {
                                named.insert(u128::from_str_radix(h, 16)?);
                            }
                        }
                    }
                }
            }
            let mut msgs = vec![];
            for (path, size) in files.iter().filter(|_| !named.is_empty()) {
                let at = Self::at(&st.mprefix, &un_uri(path).map_err(anyhow::Error::msg)?)?;
                let (_, bytes) = (self.get_object(&at, *size).await?)
                    .with_context(|| format!("{path}: a file of the table not in the store"))?;
                msgs.extend(
                    messages_of(bytes)?
                        .into_iter()
                        .filter(|m| named.contains(&m.hash)),
                );
            }
            if !msgs.is_empty() {
                out.insert(mp, (msgs, accept, epoch));
            }
        }
        Ok(out)
    }

    #[cfg(feature = "agents")]
    /// The messages the spans of `parts` name that their partitions (a topic and day each)
    /// do not hold yet, written as a file a partition, and committed with the messages table's
    /// removes (a deleted stream's files, expired ones) in one version, `PutMode::Create`.
    /// Refused, the versions missed are read, and if one touched a partition of these topics
    /// the pass goes (the ExportCompact model's `topic_check`): what it chose may be there now.
    async fn commit_messages(
        &self,
        node: &LocalNode,
        st: &mut State,
        parts: &[(Part, Vec<Row>)],
        spans_removes: &[String],
        now: u64,
    ) -> Result<()> {
        let removes = self.follow(node, st.mtable.as_ref().context("no table")?, now);
        let mut by: BTreeMap<Part, (std::collections::HashSet<u128>, Vec<Message>, u64, u64)> =
            BTreeMap::new();
        // (what surviving spans still name of the files removed, written again: against the
        // spans table as it is, the versions other writers made read first)
        let carried = match removes.is_empty() {
            true => BTreeMap::new(),
            false => {
                self.catch_up(st, false).await?;
                self.carried(node, st, &removes, spans_removes, now).await?
            }
        };
        for (mp, (msgs, at, ep)) in carried {
            if !by.contains_key(&mp) {
                let known = self.known(st, &mp, &removes, now).await?;
                by.insert(mp.clone(), (known, vec![], 0, 0));
            }
            let (known, new, accept, epoch) = by.get_mut(&mp).context("a partition")?;
            for m in msgs.into_iter().filter(|m| known.insert(m.hash)) {
                new.push(m);
                (*accept, *epoch) = ((*accept).max(at), (*epoch).max(ep));
            }
        }
        for (part, rows) in parts {
            let mp = Part {
                topic: part.topic.clone(),
                key: None,
                dt: part.dt.clone(),
                hr: None,
            };
            if !by.contains_key(&mp) {
                let known = self.known(st, &mp, &removes, now).await?;
                by.insert(mp.clone(), (known, vec![], 0, 0));
            }
            let (known, new, accept, epoch) = by.get_mut(&mp).context("a partition")?;
            for r in rows {
                for m in r.messages.iter().filter(|m| known.insert(m.hash)) {
                    new.push(m.clone());
                    (*accept, *epoch) = ((*accept).max(r.accept_ms), (*epoch).max(r.epoch));
                }
            }
        }
        let v = st.mtable.as_ref().context("no table")?.next;
        let mut adds = vec![];
        for (n, (mp, (_, mut new, accept, epoch))) in by.into_iter().enumerate() {
            let (Some(min), Some(max)) = (
                new.iter().map(|m| m.first_seen_ns / 1000).min(),
                new.iter().map(|m| m.first_seen_ns / 1000).max(),
            ) else {
                continue;
            };
            new.sort_by(|a, b| {
                (&a.conversation_id, a.first_seen_ns).cmp(&(&b.conversation_id, b.first_seen_ns))
            });
            let bytes = write_messages(&new)?;
            let r = rand::random::<u64>();
            let name = format!(
                "{}/{min}-{max}-{}-{v}_{n}-{r:016x}.parquet",
                mp.dir(),
                node.cfg.id
            );
            let size = bytes.len() as u64;
            self.put_object(
                &Self::at(&st.mprefix, &name)?,
                bytes.into(),
                PutMode::Create,
            )
            .await?;
            // (a message's file is kept a day past the newest span that first named one of
            // its messages: a later span of its day names them too; one that outlives it has
            // them written again by the commit that removes the file, `carried`)
            let tags = BTreeMap::from([
                (
                    "maxAcceptMs".into(),
                    accept.saturating_add(DAY_MS).to_string(),
                ),
                ("maxEpoch".into(), epoch.to_string()),
            ]);
            let hashes = new.iter().map(|m| m.hash).collect();
            let path = uri(&name);
            (st.known.entry(mp.clone()).or_default().1).insert(path.clone(), hashes);
            adds.push(Action {
                add: Some(Add {
                    path,
                    partition_values: mp.values(),
                    size,
                    modification_time: now,
                    data_change: true,
                    tags,
                }),
                ..Default::default()
            });
        }
        let topics: std::collections::BTreeSet<String> =
            parts.iter().map(|(p, _)| p.topic.clone()).collect();
        loop {
            let table = st.mtable.as_ref().context("no table")?;
            let mut actions = adds.clone();
            for path in removes.iter().filter(|p| table.files.contains_key(*p)) {
                actions.push(Action {
                    remove: Some(Remove {
                        path: path.clone(),
                        deletion_timestamp: now,
                        data_change: true,
                    }),
                    ..Default::default()
                });
            }
            if actions.is_empty() {
                return Ok(());
            }
            let bytes = encode(&actions);
            let at = commit_path(&st.mprefix, table.next);
            let put = (self.put_object(&at, bytes.clone().into(), PutMode::Create)).await;
            if !matches!(put, Err(object_store::Error::AlreadyExists { .. })) {
                put?;
                let table = st.mtable.as_mut().context("no table")?;
                table.apply(&bytes)?;
                self.stats.commits.fetch_add(1, Relaxed);
                return self.checkpointed(&st.mprefix, Some(table), now).await;
            }
            self.messages_moved(st, &topics, true).await?;
        }
    }

    #[cfg(feature = "agents")]
    /// The hashes of the messages partition `mp` holds: its live files' (the ExportCompact
    /// model's `live_set`), less those `removes` takes, each file's read once and held.
    async fn known(
        &self,
        st: &mut State,
        mp: &Part,
        removes: &[String],
        now: u64,
    ) -> Result<std::collections::HashSet<u128>> {
        let table = st.mtable.as_ref().context("no table")?;
        let files: Vec<(String, u64)> = (table.files.iter())
            .filter(|(p, _)| !removes.contains(p))
            .filter(|(p, _)| Part::of_path(p, &MESSAGES_LAYOUT).is_ok_and(|x| x == *mp))
            .map(|(p, f)| (p.clone(), f.size))
            .collect();
        let held = st.known.entry(mp.clone()).or_default();
        held.0 = now;
        let mut out = std::collections::HashSet::new();
        for (path, size) in files {
            if !held.1.contains_key(&path) {
                let at = Self::at(&st.mprefix, &un_uri(&path).map_err(anyhow::Error::msg)?)?;
                let (_, bytes) = (self.get_object(&at, size).await?)
                    .with_context(|| format!("{path}: a file of the table not in the store"))?;
                let hashes = messages_of(bytes)?.iter().map(|m| m.hash).collect();
                held.1.insert(path.clone(), hashes);
            }
            out.extend(&held.1[&path]);
        }
        // (the files no longer live let go)
        held.1.retain(|p, _| table.files.contains_key(p));
        Ok(out)
    }

    /// Compaction (E5, the ExportCompact model): each partition of the table (or `messages`
    /// table) holding `compact_files` files under `target_file_bytes` has them merged into one,
    /// the smallest first up to `target_file_bytes`, and committed as one version that removes
    /// them and adds it, `PutMode::Create` (`create`). The merged file holds their rows less
    /// those of a log deleted below or past retention (a messages file's whole), and is dropped
    /// if a delete came while it was written (`drop_deleted`); refused, it commits on the
    /// versions missed only while every file it merges is live in them (`live_check`).
    /// Limitation: a merged file under `target_file_bytes` is merged again with the next ones, a
    /// row rewritten about every `compact_files` commits of its partition; size tiers if that
    /// rewriting costs
    async fn compact(
        &self,
        node: &LocalNode,
        st: &mut State,
        messages: bool,
        now: u64,
    ) -> Result<()> {
        if self.cfg.compact_files < 2 {
            return Ok(());
        }
        let table = Self::table_of(st, messages).1.context("no table")?;
        let mut by: BTreeMap<String, Vec<(String, File)>> = BTreeMap::new();
        // (a messages file of deleted or expired spans alone is the removing commit's, which
        // writes again what surviving spans name: `merge` drops a merge that holds one, the
        // ExportCompact model's `carry`; the pass's commit removes it first, its removes due)
        for (path, f) in table
            .files
            .iter()
            .filter(|(_, f)| f.size < self.cfg.target_file_bytes)
        {
            let dir = path.rsplit_once('/').map_or("", |d| d.0);
            by.entry(dir.to_string())
                .or_default()
                .push((path.clone(), f.clone()));
        }
        for (dir, mut files) in by
            .into_iter()
            .filter(|(_, f)| f.len() >= self.cfg.compact_files)
        {
            files.sort_by_key(|(p, f)| (f.size, p.clone()));
            let mut total = 0;
            let picked: Vec<(String, File)> = (files.into_iter())
                .take_while(|(_, f)| {
                    total += f.size;
                    total <= self.cfg.target_file_bytes
                })
                .collect();
            if picked.len() >= 2 {
                self.merge(node, st, messages, &dir, picked, now).await?;
            }
        }
        Ok(())
    }

    /// The root and table of the export (or, `_messages`, of the messages table beside it,
    /// where a build has one).
    fn table_of(st: &mut State, _messages: bool) -> (&Path, Option<&mut Table>) {
        #[cfg(feature = "agents")]
        if _messages {
            return (&st.mprefix, st.mtable.as_mut());
        }
        (&st.prefix, st.table.as_mut())
    }

    /// The schema and partitions of the export's table (or, `_messages`, the messages table's).
    fn shape(&self, _messages: bool) -> (String, Layout) {
        #[cfg(feature = "agents")]
        if _messages {
            return (messages_schema(), MESSAGES_LAYOUT);
        }
        (self.cfg.schema_string(), self.cfg.layout())
    }

    /// One compaction of `compact`: `picked`, files of the partition at `dir`, merged.
    async fn merge(
        &self,
        node: &LocalNode,
        st: &mut State,
        messages: bool,
        dir: &str,
        picked: Vec<(String, File)>,
        now: u64,
    ) -> Result<()> {
        let topic = picked[0].1.topic.clone();
        let floor = self.floor(node, &topic);
        let keep = node.class(&topic).and_then(|c| c.1.remote_retention_ms);
        let live = |accept: u64| keep.is_none_or(|k| accept.saturating_add(k) >= now);
        let prefix = Self::table_of(st, messages).0.clone();
        let (mut accept, mut epoch, mut rows, mut dropped) = (0, 0, vec![], false);
        #[cfg(feature = "agents")]
        let mut msgs = vec![];
        for (path, f) in &picked {
            // (a messages file of deleted or expired spans is not merged: the commit that
            // removes it writes again what surviving spans name, the ExportCompact model's
            // `carry`; one a delete made so since `compact` picked it drops the merge)
            #[cfg(feature = "agents")]
            if messages {
                if f.max_epoch < floor || !live(f.max_accept_ms) {
                    return Ok(());
                }
                let at = Self::at(&prefix, &un_uri(path).map_err(anyhow::Error::msg)?)?;
                let (_, bytes) = (self.get_object(&at, f.size).await?)
                    .with_context(|| format!("{path}: a file of the table not in the store"))?;
                msgs.extend(messages_of(bytes)?);
                (accept, epoch) = (accept.max(f.max_accept_ms), epoch.max(f.max_epoch));
                continue;
            }
            for r in self.read_file(&prefix, path, f.size).await? {
                match r.epoch >= floor && live(r.accept_ms) {
                    true => {
                        (accept, epoch) = (accept.max(r.accept_ms), epoch.max(r.epoch));
                        rows.push(r);
                    }
                    false => dropped = true,
                }
            }
        }
        let v = Self::table_of(st, messages).1.context("no table")?.next;
        let r = rand::random::<u64>();
        let times = |t: Vec<u64>| (t.iter().min().copied(), t.iter().max().copied());
        let (bytes, (min, max)) = match messages {
            #[cfg(feature = "agents")]
            true => {
                msgs.sort_by(|a, b| {
                    (&a.conversation_id, a.first_seen_ns)
                        .cmp(&(&b.conversation_id, b.first_seen_ns))
                });
                let t = msgs
                    .iter()
                    .map(|m| (m.first_seen_ns / 1000) as u64)
                    .collect();
                (write_messages(&msgs)?, times(t))
            }
            _ => {
                #[cfg(feature = "agents")]
                let rows = self.sorted(rows.clone());
                let t = rows.iter().map(|r| r.event_time_us).collect();
                let level = if self.two() { 9 } else { 1 };
                (write_rows(&rows, &self.cfg.columns, level)?, times(t))
            }
        };
        let mut actions: Vec<Action> = (picked.iter())
            .map(|(path, _)| Action {
                remove: Some(Remove {
                    path: path.clone(),
                    deletion_timestamp: now,
                    // (a merge that dropped rows changed the table's data; review of an earlier change)
                    data_change: dropped,
                }),
                ..Default::default()
            })
            .collect();
        // (every row of the files dropped: their removes alone)
        if let (Some(min), Some(max)) = (min, max) {
            let dir = un_uri(dir).map_err(anyhow::Error::msg)?;
            let name = format!("{dir}/{min}-{max}-{}-{v}_c-{r:016x}.parquet", node.cfg.id);
            let size = bytes.len() as u64;
            self.put_object(&Self::at(&prefix, &name)?, bytes.into(), PutMode::Create)
                .await?;
            let layout = self.shape(messages).1;
            let part = Part::of_path(&uri(&name), &layout).map_err(anyhow::Error::msg)?;
            actions.push(Action {
                add: Some(Add {
                    path: uri(&name),
                    partition_values: part.values(),
                    size,
                    modification_time: now,
                    data_change: dropped,
                    tags: BTreeMap::from([
                        ("maxAcceptMs".into(), accept.to_string()),
                        ("maxEpoch".into(), epoch.to_string()),
                    ]),
                }),
                ..Default::default()
            });
        }
        ensure!(
            !std::mem::take(&mut self.faults.lock().fail_compact),
            "a test's fault: no compaction"
        );
        // (a delete since the files were read: the merged file may hold its rows; dropped)
        let overtaken = {
            let mut f = self.faults.lock();
            let o = f.overtaken > 0;
            f.overtaken = f.overtaken.saturating_sub(1);
            o
        };
        if self.floor(node, &topic) != floor || overtaken {
            return Ok(());
        }
        let bytes = encode(&actions);
        loop {
            let (prefix, table) = Self::table_of(st, messages);
            let table = table.context("no table")?;
            if picked.iter().any(|(p, _)| !table.files.contains_key(p)) {
                return Ok(());
            }
            let at = commit_path(prefix, table.next);
            let put = (self.put_object(&at, bytes.clone().into(), PutMode::Create)).await;
            if !matches!(put, Err(object_store::Error::AlreadyExists { .. })) {
                put?;
                table.apply(&bytes)?;
                self.stats.compactions.fetch_add(1, Relaxed);
                return self.checkpointed(prefix, Some(table), now).await;
            }
            // (refused: the versions missed read; the spans' watermarks checked as a commit's)
            #[cfg(feature = "agents")]
            if messages {
                self.missed(prefix, table, true).await?;
                continue;
            }
            self.catch_up(st, true).await?;
        }
    }

    /// After a commit of version `v`: a checkpoint of the table at `v` every
    /// `checkpoint_interval` commits, then `_last_checkpoint` naming it (a reader that finds the
    /// checkpoint not named reads the newest one there instead; one named is whole). Its
    /// tombstones are those within `compact_grace_ms` (Delta lets a checkpoint leave out
    /// expired ones; review of an earlier change).
    async fn checkpointed(&self, prefix: &Path, table: Option<&Table>, now: u64) -> Result<()> {
        let (n, t) = (self.cfg.checkpoint_interval, table.context("no table")?);
        let v = t.next - 1;
        if n == 0 || v == 0 || v % n != 0 {
            return Ok(());
        }
        let mut t = t.clone();
        (t.removed).retain(|_, at| at.saturating_add(self.cfg.compact_grace_ms) > now);
        let t = &t;
        let bytes = checkpoint(t)?;
        let log = prefix.clone().join("_delta_log");
        let at = log.clone().join(format!("{v:020}.checkpoint.parquet"));
        self.put_object(&at, bytes.into(), PutMode::Overwrite)
            .await?;
        let size = 2 + t.txns.len() + t.files.len() + t.removed.len();
        let last = serde_json::json!({ "version": v, "size": size }).to_string();
        let at = log.join("_last_checkpoint");
        self.put_object(&at, last.into_bytes().into(), PutMode::Overwrite)
            .await?;
        self.stats.checkpoints.fetch_add(1, Relaxed);
        Ok(())
    }

    /// The removed files `compact_grace_ms` past their remove, deleted from the store, and their
    /// tombstones let go: the table holds those of the grace alone, and so does a checkpoint
    /// (review of an earlier change: they grew without bound, and every checkpoint wrote them all).
    /// Limitation: a tombstone of a commit after the newest checkpoint is read again at a start
    /// and its file deleted again (a 404, taken); a lifecycle rule on the bucket covers orphans
    async fn purge(&self, prefix: &Path, table: Option<&mut Table>, now: u64) -> Result<()> {
        let table = table.context("no table")?;
        let due: Vec<String> = (table.removed.iter())
            .filter(|(_, t)| t.saturating_add(self.cfg.compact_grace_ms) <= now)
            .map(|(p, _)| p.clone())
            .collect();
        for p in due {
            let at = Self::at(prefix, &un_uri(&p).map_err(anyhow::Error::msg)?)?;
            self.delete_object(&at).await?;
            table.removed.remove(&p);
        }
        Ok(())
    }

    /// The export's series (the design notes).
    pub fn metrics(&self, out: &mut String) {
        type Of = fn(&Stats) -> &AtomicU64;
        let series: [(&str, Of); 10] = [
            ("rows", |s| &s.rows),
            ("files", |s| &s.files),
            ("commits", |s| &s.commits),
            ("skipped", |s| &s.skipped),
            ("late_copies", |s| &s.late_copies),
            ("removed_files", |s| &s.removed),
            ("failures", |s| &s.failures),
            ("untimed", |s| &s.untimed),
            ("compactions", |s| &s.compactions),
            ("checkpoints", |s| &s.checkpoints),
        ];
        for (name, of) in series {
            let v = of(&self.stats).load(Relaxed);
            out.push_str(&format!(
                "# TYPE icecore_export_{name}_total counter\nicecore_export_{name}_total {v}\n"
            ));
        }
        let now = crate::store::now_ms();
        let mine = |d: &&(LogId, u64)| self.route.get().is_none_or(|r| r(&d.0.stream).is_some());
        let lag = match self.dirty.all().iter().filter(mine).map(|d| d.1).min() {
            None => 0.0,
            Some(since) => now.saturating_sub(since).max(1) as f64 / 1000.0,
        };
        out.push_str(&format!(
            "# TYPE icecore_export_lag_seconds gauge\nicecore_export_lag_seconds {lag}\n"
        ));
    }
}

fn row(log: &LogId, seq: u64, t: u64, accept: u64, key: Vec<u8>, payload: Vec<u8>) -> Row {
    Row {
        stream: log.stream.clone(),
        writer: log.writer.clone(),
        epoch: log.epoch,
        seq,
        event_time_us: t,
        accept_ms: accept,
        key,
        payload,
        cols: vec![],
        messages: vec![],
    }
}

/// The Parquet schema of a file: the envelope (Delta's `long` is a signed 64-bit integer),
/// then the promoted columns, optional.
fn schema(cols: &[Column]) -> String {
    let mut s = String::from(
        "message leader0 {
    REQUIRED BYTE_ARRAY stream (UTF8);
    REQUIRED BYTE_ARRAY writer (UTF8);
    REQUIRED INT64 epoch;
    REQUIRED INT64 seq;
    REQUIRED INT64 event_time_us;
    REQUIRED INT64 accept_ms;
    REQUIRED BYTE_ARRAY key;
    REQUIRED BYTE_ARRAY payload;
",
    );
    for c in cols {
        let t = match c.kind {
            Kind::String => "BYTE_ARRAY",
            Kind::Long => "INT64",
            Kind::Double => "DOUBLE",
            Kind::Map => {
                s.push_str(&format!(
                    "    OPTIONAL group {} (MAP) {{\n      REPEATED group key_value {{\n        \
                     REQUIRED BYTE_ARRAY key (UTF8);\n        OPTIONAL BYTE_ARRAY value (UTF8);\n      \
                     }}\n    }}\n",
                    c.name
                ));
                continue;
            }
            #[cfg(feature = "agents")]
            Kind::Hashes => {
                s.push_str(&format!(
                    "    OPTIONAL group {} (LIST) {{\n      REPEATED group list {{\n        \
                     REQUIRED BYTE_ARRAY element (UTF8);\n      }}\n    }}\n",
                    c.name
                ));
                continue;
            }
        };
        let utf8 = if c.kind == Kind::String {
            " (UTF8)"
        } else {
            ""
        };
        s.push_str(&format!("    OPTIONAL {t} {}{utf8};\n", c.name));
    }
    s.push('}');
    s
}

/// The columns a table's files hold a Bloom filter of, where it has them: a query by one value
/// skips the files without it.
const BLOOMS: [&str; 3] = ["trace_id", "conversation_id", "hash"];

/// A file's writer properties: zstd at `level`, a Bloom filter on each of `BLOOMS` the file
/// has, sized to its `rows` (the default, a million values, is most of a megabyte a filter), no
/// dictionary for the columns of a value a row (`unique`: a dictionary of them only costs).
fn props(
    names: &[&str],
    rows: usize,
    level: i32,
    unique: &[&str],
) -> Result<parquet::file::properties::WriterPropertiesBuilder> {
    use parquet::basic::{Compression, ZstdLevel};
    use parquet::schema::types::ColumnPath;
    // (min and max a column chunk, no page index: a file of a few rows pays for every column's
    // index in its footer, and the ids a query looks up have their Bloom filters)
    let mut p = parquet::file::properties::WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(level)?))
        .set_statistics_enabled(parquet::file::properties::EnabledStatistics::Chunk);
    for &b in BLOOMS.iter().filter(|b| names.contains(b)) {
        p = p
            .set_column_bloom_filter_enabled(ColumnPath::from(b), true)
            .set_column_bloom_filter_max_ndv(ColumnPath::from(b), rows.max(1) as u64);
    }
    for &u in unique.iter().filter(|u| names.contains(u)) {
        p = p.set_column_dictionary_enabled(ColumnPath::from(u), false);
    }
    Ok(p)
}

/// `rows` as one Parquet file (one row group, zstd at `level`), their promoted columns
/// `cols`' each.
pub fn write_rows(rows: &[Row], cols: &[Column], level: i32) -> Result<Vec<u8>> {
    use parquet::data_type::{ByteArray, ByteArrayType, DoubleType, Int64Type};
    use parquet::file::writer::{SerializedColumnWriter, SerializedFileWriter};
    let schema = Arc::new(parquet::schema::parser::parse_message_type(&schema(cols))?);
    let names: Vec<&str> = cols.iter().map(|c| c.name.as_str()).collect();
    let props = props(&names, rows.len(), level, &["seq", "span_id"])?.build();
    let mut w = SerializedFileWriter::new(vec![], schema, Arc::new(props))?;
    let mut g = w.next_row_group()?;
    let bytes = |f: fn(&Row) -> &[u8]| -> Vec<ByteArray> {
        rows.iter()
            .map(|r| ByteArray::from(f(r).to_vec()))
            .collect()
    };
    let longs = |f: fn(&Row) -> u64| -> Vec<i64> { rows.iter().map(|r| f(r) as i64).collect() };
    let text = |c: &mut SerializedColumnWriter<'_>, v: Vec<ByteArray>, d: Option<&[i16]>| {
        c.typed::<ByteArrayType>()
            .write_batch(&v, d, None)
            .map(drop)
    };
    let long = |c: &mut SerializedColumnWriter<'_>, v: Vec<i64>, d: Option<&[i16]>| {
        c.typed::<Int64Type>().write_batch(&v, d, None).map(drop)
    };
    // (each leaf after the envelope's: its promoted column, and which of a map's two it is)
    let leaves: Vec<(usize, bool)> = (cols.iter().enumerate())
        .flat_map(|(i, c)| {
            [(i, false)]
                .into_iter()
                .chain((c.kind == Kind::Map).then_some((i, true)))
        })
        .collect();
    let mut n = 0;
    while let Some(mut col) = g.next_column()? {
        let c = &mut col;
        match n {
            0 => text(c, bytes(|r| r.stream.as_bytes()), None)?,
            1 => text(c, bytes(|r| r.writer.as_bytes()), None)?,
            2 => long(c, longs(|r| r.epoch), None)?,
            3 => long(c, longs(|r| r.seq), None)?,
            4 => long(c, longs(|r| r.event_time_us), None)?,
            5 => long(c, longs(|r| r.accept_ms), None)?,
            6 => text(c, bytes(|r| &r.key), None)?,
            7 => text(c, bytes(|r| &r.payload), None)?,
            leaf => {
                // (a promoted column: its values where a row has one, and each row's level)
                let (i, values) = leaves[leaf - 8];
                let vals = rows.iter().map(|r| r.cols.get(i).cloned().flatten());
                let defs: Vec<i16> = vals.clone().map(|v| i16::from(v.is_some())).collect();
                let d = Some(&defs[..]);
                match cols[i].kind {
                    Kind::String => text(c, vals.flatten().filter_map(Val::text).collect(), d)?,
                    Kind::Long => long(c, vals.flatten().filter_map(Val::long).collect(), d)?,
                    Kind::Double => {
                        let v: Vec<f64> = vals.flatten().filter_map(Val::double).collect();
                        c.typed::<DoubleType>().write_batch(&v, d, None)?;
                    }
                    Kind::Map => map_leaf(c, vals, values)?,
                    #[cfg(feature = "agents")]
                    Kind::Hashes => list_leaf(c, vals)?,
                }
            }
        };
        col.close()?;
        n += 1;
    }
    g.close()?;
    Ok(w.into_inner()?)
}

/// A map column's leaf, its keys' or its `values`': a row's members repeat (level 1 after its
/// first), defined to 0 for a null map, 1 an empty one, 2 a key (or a null value), 3 a value.
fn map_leaf(
    c: &mut parquet::file::writer::SerializedColumnWriter<'_>,
    vals: impl Iterator<Item = Option<Val>>,
    values: bool,
) -> Result<()> {
    use parquet::data_type::{ByteArray, ByteArrayType};
    let (mut out, mut defs, mut reps) = (Vec::<ByteArray>::new(), vec![], vec![]);
    for v in vals {
        let m = match v {
            Some(Val::Map(m)) => Some(m),
            _ => None,
        };
        match m.as_deref() {
            None | Some([]) => {
                defs.push(i16::from(m.is_some()));
                reps.push(0);
            }
            Some(m) => {
                for (j, (k, v)) in m.iter().enumerate() {
                    reps.push(i16::from(j > 0));
                    match (values, v) {
                        (false, _) => (out.push(k.as_bytes().into()), defs.push(2)),
                        (true, Some(v)) => (out.push(v.as_bytes().into()), defs.push(3)),
                        (true, None) => ((), defs.push(2)),
                    };
                }
            }
        }
    }
    c.typed::<ByteArrayType>()
        .write_batch(&out, Some(&defs), Some(&reps))?;
    Ok(())
}

/// A list column's leaf: a row's elements repeat (level 1 after its first), defined to 0 for
/// a null list, 1 an empty one, 2 an element.
#[cfg(feature = "agents")]
fn list_leaf(
    c: &mut parquet::file::writer::SerializedColumnWriter<'_>,
    vals: impl Iterator<Item = Option<Val>>,
) -> Result<()> {
    use parquet::data_type::{ByteArray, ByteArrayType};
    let (mut out, mut defs, mut reps) = (Vec::<ByteArray>::new(), vec![], vec![]);
    for v in vals {
        let l = match v {
            Some(Val::List(l)) => Some(l),
            _ => None,
        };
        match l.as_deref() {
            None | Some([]) => {
                defs.push(i16::from(l.is_some()));
                reps.push(0);
            }
            Some(l) => {
                for (j, e) in l.iter().enumerate() {
                    out.push(e.as_bytes().into());
                    defs.push(2);
                    reps.push(i16::from(j > 0));
                }
            }
        }
    }
    c.typed::<ByteArrayType>()
        .write_batch(&out, Some(&defs), Some(&reps))?;
    Ok(())
}

/// The rows of a Parquet file this module wrote (`write_rows`), or why it is none.
pub fn rows_of(bytes: Bytes) -> Result<Vec<Row>> {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet::record::{Field, RowAccessor};
    let r = SerializedFileReader::new(bytes)?;
    let mut out = vec![];
    for row in r.get_row_iter(None)? {
        let row = row?;
        let s = |i| -> Result<String> { Ok(row.get_string(i)?.clone()) };
        let b = |i| -> Result<Vec<u8>> { Ok(row.get_bytes(i)?.data().to_vec()) };
        let l = |i| -> Result<u64> { Ok(row.get_long(i)? as u64) };
        out.push(Row {
            stream: s(0)?,
            writer: s(1)?,
            epoch: l(2)?,
            seq: l(3)?,
            event_time_us: l(4)?,
            accept_ms: l(5)?,
            key: b(6)?,
            payload: b(7)?,
            cols: (row.get_column_iter().skip(8))
                .map(|(_, f)| match f {
                    Field::Str(s) => Some(Val::Str(s.clone())),
                    Field::Long(l) => Some(Val::Long(*l)),
                    Field::Double(d) => Some(Val::Double(*d)),
                    #[cfg(feature = "agents")]
                    Field::ListInternal(l) => Some(Val::List(
                        (l.elements().iter())
                            .filter_map(|e| e.to_json_value().as_str().map(str::to_string))
                            .collect(),
                    )),
                    Field::MapInternal(m) => Some(Val::Map(
                        (m.entries().iter())
                            .map(|(k, v)| {
                                let text = |f: &Field| match f {
                                    Field::Str(s) => Some(s.clone()),
                                    _ => None,
                                };
                                (text(k).unwrap_or_default(), text(v))
                            })
                            .collect(),
                    )),
                    _ => None,
                })
                .collect(),
            messages: vec![],
        });
    }
    Ok(out)
}

#[cfg(feature = "agents")]
/// The messages table's Parquet schema: the hash (hex), the role, the content, when first
/// seen, the conversation.
const MESSAGES: &str = "message messages {
    REQUIRED BYTE_ARRAY hash (UTF8);
    OPTIONAL BYTE_ARRAY role (UTF8);
    REQUIRED BYTE_ARRAY content (UTF8);
    REQUIRED INT64 first_seen_ns;
    OPTIONAL BYTE_ARRAY conversation_id (UTF8);
}";

#[cfg(feature = "agents")]
/// The messages table's schema, as Delta says it, with its partitions (`topic`, `dt`).
fn messages_schema() -> String {
    let field = |name: &str, t: &str| serde_json::json!({"name": name, "type": t, "nullable": true, "metadata": {}});
    let fields = [
        ("hash", "string"),
        ("role", "string"),
        ("content", "string"),
        ("first_seen_ns", "long"),
        ("conversation_id", "string"),
        ("topic", "string"),
        ("dt", "string"),
    ];
    let fields: Vec<_> = fields.iter().map(|(n, t)| field(n, t)).collect();
    serde_json::json!({"type": "struct", "fields": fields}).to_string()
}

#[cfg(feature = "agents")]
/// The messages table's partitions: its topic and day.
const MESSAGES_LAYOUT: Layout = Layout {
    key: None,
    hour: false,
};

#[cfg(feature = "agents")]
/// `rows` as one file of the messages table: the content zstd at 19 in pages of up to 8 MiB
/// (a conversation's messages share most of their text: the larger the page, the more of it
/// one frame removes), the role and conversation dictionary-coded, the hash and content not.
pub fn write_messages(rows: &[Message]) -> Result<Vec<u8>> {
    use parquet::basic::{Compression, ZstdLevel};
    use parquet::data_type::{ByteArray, ByteArrayType, Int64Type};
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::types::ColumnPath;
    let schema = Arc::new(parquet::schema::parser::parse_message_type(MESSAGES)?);
    let names = [
        "hash",
        "role",
        "content",
        "first_seen_ns",
        "conversation_id",
    ];
    let content = ColumnPath::from("content");
    let props = props(&names, rows.len(), 9, &["hash", "content"])?
        .set_column_compression(content.clone(), Compression::ZSTD(ZstdLevel::try_new(19)?))
        .set_column_data_page_size_limit(content, 8 << 20)
        .build();
    let mut w = SerializedFileWriter::new(vec![], schema, Arc::new(props))?;
    let mut g = w.next_row_group()?;
    let text = |f: &dyn Fn(&Message) -> String| -> Vec<ByteArray> {
        rows.iter()
            .map(|m| ByteArray::from(f(m).into_bytes()))
            .collect()
    };
    // (an optional column's values where a row has one, and each row's level)
    let opt = |f: fn(&Message) -> Option<&String>| -> (Vec<ByteArray>, Vec<i16>) {
        let v = rows
            .iter()
            .filter_map(|m| f(m).map(|c| c.as_bytes().into()));
        (
            v.collect(),
            rows.iter().map(|m| i16::from(f(m).is_some())).collect(),
        )
    };
    let (roles, role_defs) = opt(|m| m.role.as_ref());
    let (conv, defs) = opt(|m| m.conversation_id.as_ref());
    let mut n = 0;
    while let Some(mut col) = g.next_column()? {
        let c = &mut col;
        let strs =
            |c: &mut parquet::file::writer::SerializedColumnWriter<'_>, v: &[ByteArray], d| {
                c.typed::<ByteArrayType>().write_batch(v, d, None).map(drop)
            };
        match n {
            0 => strs(c, &text(&|m| hex(m.hash)), None)?,
            1 => strs(c, &roles, Some(&role_defs))?,
            2 => strs(c, &text(&|m| m.content.clone()), None)?,
            3 => {
                let v: Vec<i64> = rows.iter().map(|m| m.first_seen_ns).collect();
                c.typed::<Int64Type>().write_batch(&v, None, None)?;
            }
            _ => strs(c, &conv, Some(&defs))?,
        }
        col.close()?;
        n += 1;
    }
    g.close()?;
    Ok(w.into_inner()?)
}

#[cfg(feature = "agents")]
/// The rows of a messages file this module wrote (`write_messages`), or why it is none.
pub fn messages_of(bytes: Bytes) -> Result<Vec<Message>> {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet::record::RowAccessor;
    let r = SerializedFileReader::new(bytes)?;
    let mut out = vec![];
    for row in r.get_row_iter(None)? {
        let row = row?;
        let hash = row.get_string(0)?;
        ensure!(hash.len() == 32, "a bad hash: {hash:?}");
        out.push(Message {
            hash: u128::from_str_radix(hash, 16)?,
            role: row.get_string(1).ok().cloned(),
            content: row.get_string(2)?.clone(),
            first_seen_ns: row.get_long(3)?,
            conversation_id: row.get_string(4).ok().cloned(),
        });
    }
    Ok(out)
}

/// What a reader of the table at `url` reads: every live file's rows, each with the file's
/// partition (a check, and the acceptance scenarios' reader where they do not run DuckDB).
pub async fn scan(url: &str) -> Result<Vec<(Part, Row)>> {
    let x = Exporter::open(&serde_json::from_value(serde_json::json!({ "url": url }))?)?;
    let table = x.read_log_table(&x.prefix).await?;
    let mut out = vec![];
    for (path, f) in &table.files {
        let layout = table.layout.as_ref().context("a table with no metaData")?;
        let part = Part::of_path(path, layout).map_err(anyhow::Error::msg)?;
        for r in x.read_file(&x.prefix, path, f.size).await? {
            out.push((part.clone(), r));
        }
    }
    Ok(out)
}

/// The live files of the table at `url`, by their paths in it (as its adds name them).
pub async fn live_files(url: &str) -> Result<Vec<String>> {
    let x = Exporter::open(&serde_json::from_value(serde_json::json!({ "url": url }))?)?;
    Ok(x.read_log_table(&x.prefix)
        .await?
        .files
        .into_keys()
        .collect())
}

#[cfg(feature = "agents")]
/// What a reader of the messages table at `url` reads: each live file's messages, with its
/// partition.
pub async fn scan_messages(url: &str) -> Result<Vec<(Part, Message)>> {
    let x = Exporter::open(&serde_json::from_value(serde_json::json!({ "url": url }))?)?;
    let table = x.read_log_table(&x.prefix).await?;
    let mut out = vec![];
    for (path, f) in &table.files {
        let part = Part::of_path(path, &MESSAGES_LAYOUT).map_err(anyhow::Error::msg)?;
        let at = Exporter::at(&x.prefix, &un_uri(path).map_err(anyhow::Error::msg)?)?;
        let (_, bytes) = (x.get_object(&at, f.size).await?)
            .with_context(|| format!("{path}: a file of the table not in the store"))?;
        out.extend(messages_of(bytes)?.into_iter().map(|m| (part.clone(), m)));
    }
    Ok(out)
}

impl Exporter {
    /// The table as its log says: from the newest checkpoint in `_delta_log/` (if any), then
    /// each commit after it in order (`Table::apply`). `_last_checkpoint`, for other readers,
    /// is not read: a writer of an older version may have put it last, or its checkpoint may be
    /// gone (review of an earlier change).
    async fn read_log_table(&self, prefix: &Path) -> Result<Table> {
        let dir = prefix.clone().join("_delta_log");
        let listed = self.list_objects(&dir).await?;
        let mut versions: Vec<(u64, Path)> = (listed.iter())
            .filter_map(|m| Some((version_of(m.location.filename()?)?, m.location.clone())))
            .collect();
        versions.sort();
        let newest = (listed.iter())
            .filter_map(|m| {
                let v = m.location.filename()?.strip_suffix(".checkpoint.parquet")?;
                (v.len() == 20).then(|| v.parse::<u64>().ok())?
            })
            .max();
        let mut table = Table::default();
        if let Some(v) = newest {
            let at = dir.clone().join(format!("{v:020}.checkpoint.parquet"));
            let (_, bytes) = (self.get_object(&at, 1 << 30).await?)
                .with_context(|| format!("{at}: gone while read"))?;
            table = Table::of_checkpoint(bytes, v).with_context(|| format!("{at}"))?;
        }
        let from = table.next;
        for (v, path) in versions.into_iter().filter(|(v, _)| *v >= from) {
            ensure!(
                v == table.next,
                "the Delta log has no version {}",
                table.next
            );
            let (_, bytes) = (self.get_object(&path, 1 << 30).await?)
                .with_context(|| format!("{path}: gone while read"))?;
            table.apply(&bytes).with_context(|| format!("{path}"))?;
        }
        Ok(table)
    }
}

/// The codecs: a partition's directory, a Delta commit and a Parquet file read back as written,
/// and damage refused.
#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    #[cfg(feature = "agents")]
    proptest! {
        /// Why (review of an earlier change's CI): a log is decoded on what its events say, so every event
        /// the codec stores, whole or the first chunk of a large one, says it, and no plain
        /// event does, nor a damaged head of an encoded one.
        #[test]
        fn an_encoded_event_says_so_and_a_plain_one_does_not(
            events in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..300), 1..6),
            large in any::<bool>(),
            plain in prop::collection::vec(any::<u8>(), 0..64),
            text in ".{0,64}",
            hit in 0usize..7,
        ) {
            let mut enc = crate::extents::Encoder::new(crate::extents::Extents::default());
            let max = if large { 64 } else { crate::chunks::CHUNK_BYTES };
            for (seq, e) in events.iter().enumerate() {
                let stored = enc.encode(seq as u64, e).unwrap();
                let mut chunks = crate::chunks::chunks(&stored, max);
                let first = chunks.next().unwrap();
                prop_assert!(encoded(&first));
                let mut damaged = first.to_vec();
                let i = hit.min(damaged.len() - 1);
                damaged[i] ^= 0x40;
                prop_assert!(!encoded(&damaged) || hit == 2, "{hit}");
                for rest in chunks {
                    prop_assert!(!encoded(&rest));
                }
            }
            prop_assert!(!encoded(text.as_bytes()));
            prop_assert!(!encoded(&plain));
            // (an event far from its chain's root: its `back` takes more than a byte)
            for back in [&[0x81, 0x01][..], &[0xff, 0xff, 0x03][..]] {
                let p = [&[crate::chunks::WHOLE, crate::extents::VERSION][..], back, &[0x28, 0xb5, 0x2f, 0xfd, 0]].concat();
                prop_assert!(encoded(&p), "{back:?}");
            }
        }
    }

    /// Why (E3, mutants of an earlier change): the Bloom filter is the trace_id column's, a table promoting
    /// it alone gets one, and a column of another name none.
    #[test]
    fn only_a_column_named_trace_id_gets_a_bloom_filter() {
        use parquet::file::reader::{FileReader, SerializedFileReader};
        for (name, bloom) in [("trace_id", true), ("span_id", false)] {
            let col = Column {
                name: name.into(),
                from: Source::Json("/t".into()),
                kind: Kind::String,
            };
            let row = Row {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
                seq: 0,
                event_time_us: 0,
                accept_ms: 0,
                key: vec![],
                payload: vec![],
                cols: vec![Some(Val::Str("ab".into()))],
                messages: vec![],
            };
            let bytes = Bytes::from(write_rows(&[row], &[col], 1).unwrap());
            let r = SerializedFileReader::new(bytes).unwrap();
            let schema = r.metadata().file_metadata().schema_descr();
            let i = (0..schema.num_columns()).find(|&i| schema.column(i).name() == name);
            let chunk = r.metadata().row_group(0).column(i.unwrap());
            assert_eq!(chunk.bloom_filter_offset().is_some(), bloom, "{name}");
        }
    }

    /// A key's partition value: any value as `key_value` says it, the overflow's, or null.
    fn value() -> impl Strategy<Value = Option<String>> {
        prop_oneof![
            ".{0,8}".prop_map(|v| Some(key_value(&v))),
            Just(Some(OTHER.to_string())),
            Just(None),
        ]
    }

    fn part() -> impl Strategy<Value = Part> {
        (
            ".{0,12}",
            prop::option::of(value()),
            "[0-9]{4}-[0-9]{2}-[0-9]{2}",
            prop::option::of(0u8..24),
        )
            .prop_map(|(topic, key, dt, hr)| Part {
                topic,
                key: key.map(|v| ("sym".to_string(), v)),
                dt,
                hr,
            })
    }

    fn layout(p: &Part) -> Layout {
        Layout {
            key: p.key.as_ref().map(|k| k.0.clone()),
            hour: p.hr.is_some(),
        }
    }

    fn config(l: &Layout) -> ExportConfig {
        let mut c: ExportConfig =
            serde_json::from_value(serde_json::json!({"url": "memory:///"})).unwrap();
        c.hour = l.hour;
        c.key = (l.key.clone()).map(|name| KeyConfig {
            name,
            from: Source::DedupKey,
            hash: None,
        });
        c
    }

    /// Why (E4): an operator's `kind: map` column (on every build) is typed in the
    /// table's schema as Delta's `map<string, string>` of nullable values, so a reader of the
    /// table takes it as one; the table it makes is one this export fits.
    #[test]
    fn a_map_column_is_typed_as_delta_s_map() {
        let mut o = config(&Layout {
            key: None,
            hour: false,
        });
        o.columns = vec![Column {
            name: "m".into(),
            from: Source::DedupKey,
            kind: Kind::Map,
        }];
        let schema: serde_json::Value = serde_json::from_str(&o.schema_string()).unwrap();
        let m = (schema["fields"].as_array().unwrap().iter())
            .find(|f| f["name"] == "m")
            .unwrap();
        let want = serde_json::json!({
            "type": "map", "keyType": "string", "valueType": "string", "valueContainsNull": true,
        });
        assert_eq!(m["type"], want);
        let table = Table {
            layout: Some(o.layout()),
            schema: Some(o.schema_string()),
            ..Table::default()
        };
        assert!(o.fits(&table).is_ok());
    }

    /// Why (review of an earlier change): an `otel_traces` table made before E4 (its attributes strings, no
    /// messages) is typed otherwise than this export writes, and its columns are fixed: it is
    /// refused by what it is and what to do (export to a new url), not as any other mismatch.
    #[cfg(feature = "agents")]
    #[test]
    fn an_otel_traces_table_made_before_e4_is_refused_by_name() {
        let mut o = config(&Layout {
            key: None,
            hour: false,
        });
        o.kind = ExportKind::OtelTraces;
        o.preset().unwrap();
        let mut table = Table {
            layout: Some(o.layout()),
            schema: Some(o.schema_string()),
            ..Table::default()
        };
        assert!(o.fits(&table).is_ok());
        let mut e3 = o.clone();
        (e3.columns.iter_mut())
            .filter(|c| c.name.ends_with("_attributes"))
            .for_each(|c| c.kind = Kind::String);
        table.schema = Some(e3.schema_string());
        let e = format!("{:#}", o.fits(&table).unwrap_err());
        assert!(e.contains("before E4") && e.contains("new url"), "{e}");
        for other in ["{}", "not json"] {
            table.schema = Some(other.into());
            let e = format!("{:#}", o.fits(&table).unwrap_err());
            assert!(e.contains("typed otherwise"), "{e}");
        }
    }

    fn add() -> impl Strategy<Value = (Part, u64, u64, u64)> {
        (part(), any::<u64>(), any::<u64>(), any::<u64>())
    }

    fn add_of(p: &Part, n: usize, size: u64, accept: u64, epoch: u64) -> Action {
        Action {
            add: Some(Add {
                path: uri(&format!("{}/0-1-0-{n}_0.parquet", p.dir())),
                partition_values: p.values(),
                size,
                modification_time: 1,
                data_change: true,
                tags: BTreeMap::from([
                    ("maxAcceptMs".into(), accept.to_string()),
                    ("maxEpoch".into(), epoch.to_string()),
                ]),
            }),
            ..Default::default()
        }
    }

    fn first(l: &Layout) -> Vec<Action> {
        vec![
            Action {
                protocol: Some(Protocol {
                    min_reader_version: 1,
                    min_writer_version: 2,
                }),
                ..Default::default()
            },
            Action {
                meta: Some(Meta {
                    id: "t".into(),
                    format: Format {
                        provider: "parquet".into(),
                        options: BTreeMap::new(),
                    },
                    schema_string: config(l).schema_string(),
                    partition_columns: l.columns(),
                    configuration: BTreeMap::new(),
                    created_time: None,
                }),
                ..Default::default()
            },
        ]
    }

    proptest! {
        /// Why: a stream's name is a partition's directory, read back by every engine (and by
        /// the node's replay, which refuses an add whose path is not its partition). Any name
        /// round-trips, and a directory is read only in the form `escape` writes: anything
        /// else (a needless or lower-case escape, one cut short, a byte no escape writes) is
        /// refused, so one value has one directory.
        #[test]
        fn a_partition_value_round_trips_and_only_its_escape_reads(v in ".{0,16}", junk in "[%a-zA-Z0-9=/ .]{0,8}") {
            prop_assert_eq!(unescape(&escape(&v)).unwrap(), v.clone());
            if let Ok(back) = unescape(&junk) {
                prop_assert_eq!(escape(&back), junk);
            }
        }

        /// Why: an add's path says its partition, and the replay refuses one that does not:
        /// any partition's path reads back as it, and a path damaged anywhere (a byte flipped
        /// or cut) reads as no partition or as one whose own path it is.
        #[test]
        fn a_file_s_path_reads_back_as_its_partition_and_damage_is_refused(p in part(), at in any::<prop::sample::Index>(), x in 1u8..255) {
            let l = layout(&p);
            let path = uri(&format!("{}/1-2-0-3_0.parquet", p.dir()));
            prop_assert_eq!(Part::of_path(&path, &l).unwrap(), p.clone());
            let other_hour = Layout { hour: !l.hour, ..l.clone() };
            prop_assert!(Part::of_path(&path, &other_hour).is_err());
            let other_key = Layout { key: if l.key.is_some() { None } else { Some("sym".into()) }, ..l.clone() };
            prop_assert!(Part::of_path(&path, &other_key).is_err());
            let i = at.index(path.len());
            let mut d = path.clone().into_bytes();
            d[i] ^= x;
            for bad in [String::from_utf8_lossy(&d).to_string(), path[..i].to_string()] {
                if let Ok(q) = Part::of_path(&bad, &l) {
                    prop_assert!(bad.starts_with(&format!("{}/", uri(&q.dir()))), "{} read as {:?}", bad, q);
                }
            }
        }

        /// Why: the table is its log, replayed at every start: the files, removes and
        /// watermarks committed are what the replay holds, version by version.
        #[test]
        fn a_delta_log_replays_to_what_was_committed(adds in prop::collection::vec(add(), 0..6), gone in prop::collection::vec(any::<prop::sample::Index>(), 0..3), wms in prop::collection::vec(("[a-z]{1,3}", any::<u64>()), 0..4), hour: bool, keyed: bool) {
            let l = Layout { key: keyed.then(|| "sym".to_string()), hour };
            let mut t = Table::default();
            t.apply(&encode(&first(&l))).unwrap();
            let adds: Vec<_> = adds.into_iter().map(|(mut p, s, a, e)| {
                p.hr = p.hr.filter(|_| hour).or(hour.then_some(7));
                p.key = if keyed { Some(p.key.unwrap_or(("sym".into(), None))) } else { None };
                (p, s, a, e)
            }).collect();
            let mut actions: Vec<Action> = adds.iter().enumerate().map(|(n, (p, s, a, e))| add_of(p, n, *s, *a, *e)).collect();
            let mut want = BTreeMap::new();
            for (n, (p, s, a, e)) in adds.iter().enumerate() {
                let path = uri(&format!("{}/0-1-0-{n}_0.parquet", p.dir()));
                want.insert(path, File { topic: p.topic.clone(), size: *s, max_accept_ms: *a, max_epoch: *e });
            }
            let mut next = 1;
            if !actions.is_empty() {
                t.apply(&encode(&actions)).unwrap();
                next += 1;
            }
            actions.clear();
            let mut removed = BTreeMap::new();
            for g in &gone {
                if want.is_empty() {
                    break;
                }
                let path = want.keys().nth(g.index(want.len())).unwrap().clone();
                want.remove(&path);
                removed.insert(path.clone(), 9);
                actions.push(Action { remove: Some(Remove { path, deletion_timestamp: 9, data_change: true }), ..Default::default() });
            }
            let mut txns = HashMap::new();
            for (app, v) in &wms {
                txns.insert(app.clone(), *v);
                actions.push(Action { txn: Some(Txn { app_id: app.clone(), version: *v, last_updated: None }), ..Default::default() });
            }
            if !actions.is_empty() {
                t.apply(&encode(&actions)).unwrap();
                next += 1;
            }
            prop_assert_eq!(t.next, next);
            prop_assert_eq!(t.layout, Some(l));
            prop_assert_eq!(&t.files, &want);
            prop_assert_eq!(&t.removed, &removed);
            prop_assert_eq!(&t.txns, &txns);
            for line in encode(&actions).split(|&c| c == b'\n').filter(|l| !l.is_empty()) {
                let back: Action = serde_json::from_slice(line).unwrap();
                prop_assert!(actions.contains(&back));
            }
        }

        /// Why: a commit damaged is refused whole, never applied in part: one cut anywhere but
        /// at its end, an add whose path is not its partition or without its tags, a protocol
        /// this node does not write, and a schema partitioned otherwise.
        #[test]
        fn a_damaged_commit_is_refused_whole(p in part(), cut in any::<prop::sample::Index>()) {
            let mut t = Table::default();
            let l = Layout { key: None, hour: false };
            t.apply(&encode(&first(&l))).unwrap();
            let p = Part { hr: None, key: None, ..p };
            let good = encode(&[add_of(&p, 0, 1, 2, 3)]);
            let i = cut.index(good.len() - 1);
            prop_assert!(t.clone().apply(&good[..i]).is_err(), "cut at {}", i);
            let mut wrong = add_of(&p, 0, 1, 2, 3);
            wrong.add.as_mut().unwrap().partition_values.insert("dt".into(), Some("1999-01-01x".into()));
            prop_assert!(t.clone().apply(&encode(&[wrong])).is_err());
            let mut untagged = add_of(&p, 0, 1, 2, 3);
            untagged.add.as_mut().unwrap().tags.clear();
            prop_assert!(t.clone().apply(&encode(&[untagged])).is_err());
            let mut newer = first(&l);
            newer[0].protocol.as_mut().unwrap().min_reader_version = 3;
            prop_assert!(Table::default().apply(&encode(&newer)).is_err());
            prop_assert!(Table::default().apply(&encode(&first(&l)[1..])).is_err(), "no protocol first");
            let (hourly, keyed) = (Layout { hour: true, ..l.clone() }, Layout { key: Some("sym".into()), ..l.clone() });
            prop_assert!(t.clone().apply(&encode(&first(&hourly)[1..])).is_err());
            prop_assert!(t.clone().apply(&encode(&first(&keyed)[1..])).is_err());
            prop_assert!(Table::default().apply(&encode(&[add_of(&p, 0, 1, 2, 3)])).is_err(), "an add before metaData");
            let before = t.clone();
            let bad = [good.clone(), br#"{"add":1}"#.to_vec(), vec![b'\n']].concat();
            prop_assert!(t.apply(&bad).is_err());
            prop_assert_eq!(t, before);
        }

        /// Why: a file holds the envelope as read; any rows come back as written, and a file
        /// cut short is refused.
        #[test]
        fn a_parquet_file_round_trips_and_a_cut_one_is_refused(rows in prop::collection::vec((".{0,6}", "[a-z]{0,4}", any::<u64>(), any::<u64>(), any::<u64>(), any::<u64>(), prop::collection::vec(any::<u8>(), 0..8), prop::collection::vec(any::<u8>(), 0..40), (prop::option::of(".{0,4}"), prop::option::of(any::<i64>()), prop::option::of(-1e9f64..1e9), prop::option::of(prop::collection::vec((".{0,4}", prop::option::of(".{0,4}")), 0..4)))), 1..20), cut in any::<prop::sample::Index>()) {
            // (and a map column, E4's attributes: null, empty, or members whose values may be null)
            let cols: Vec<Column> = [("s", Kind::String), ("l", Kind::Long), ("d", Kind::Double), ("m", Kind::Map)]
                .map(|(n, kind)| Column { name: n.into(), from: Source::DedupKey, kind }).to_vec();
            let rows: Vec<Row> = rows.into_iter().map(|(stream, writer, epoch, seq, event_time_us, accept_ms, key, payload, (s, l, d, m))| Row {
                stream, writer, epoch, seq, event_time_us, accept_ms, key, payload,
                cols: vec![s.map(Val::Str), l.map(Val::Long), d.map(Val::Double), m.map(Val::Map)],
                messages: vec![],
            }).collect();
            let file = write_rows(&rows, &cols, 1).unwrap();
            prop_assert_eq!(rows_of(Bytes::from(file.clone())).unwrap(), rows);
            let i = cut.index(file.len());
            prop_assert!(rows_of(Bytes::from(file[..i].to_vec())).is_err());
        }
    }

    #[cfg(feature = "agents")]
    proptest! {
        /// Why (E5): a message is named by its hash, of its role and content: the same role
        /// and content (whatever its keys' order, or sent as a string of it) one hash, another
        /// role or content another, so a conversation's repeated history is one row its spans
        /// name; its content is the message less its role.
        #[test]
        fn a_message_is_named_by_its_role_and_content(role in "[a-z]{0,6}", other in "[a-z]{0,6}", text in ".{0,20}", more in ".{0,20}") {
            let m = |r: &str, t: &str| serde_json::json!({"role": r, "parts": [{"type": "text", "content": t}]});
            let a = messages(&serde_json::json!([m(&role, &text)]));
            prop_assert_eq!(a.len(), 1);
            prop_assert_eq!(a[0].role.as_deref(), Some(role.as_str()));
            let sent = serde_json::Value::String(serde_json::json!([m(&role, &text)]).to_string());
            prop_assert_eq!(&messages(&sent), &a);
            let reordered: serde_json::Value = serde_json::from_str(&format!(
                r#"[{{"parts":[{{"content":{},"type":"text"}}],"role":{}}}]"#,
                serde_json::Value::from(text.clone()), serde_json::Value::from(role.clone()),
            )).unwrap();
            prop_assert_eq!(messages(&reordered)[0].hash, a[0].hash);
            prop_assert_eq!(messages(&serde_json::json!([m(&other, &text)]))[0].hash == a[0].hash, other == role);
            prop_assert_eq!(messages(&serde_json::json!([m(&role, &more)]))[0].hash == a[0].hash, more == text);
            let content: serde_json::Value = serde_json::from_str(&a[0].content).unwrap();
            prop_assert_eq!(content, serde_json::json!({"parts": [{"type": "text", "content": text}]}));
            // (a role cut into the content names another message)
            prop_assert_ne!(hash_of(Some("ab"), "c"), hash_of(Some("a"), "bc"));
            // (review of an earlier change: a role of another type, null, none and the empty one are four
            // messages, a role not a string kept in the content)
            let one = |m: serde_json::Value| messages(&serde_json::json!([m])).remove(0);
            let roles = [
                one(serde_json::json!({ "content": "x" })),
                one(serde_json::json!({ "role": "", "content": "x" })),
                one(serde_json::json!({ "role": null, "content": "x" })),
                one(serde_json::json!({ "role": 1, "content": "x" })),
                one(serde_json::json!({ "role": "1", "content": "x" })),
            ];
            for (i, a) in roles.iter().enumerate() {
                for b in &roles[i + 1..] {
                    prop_assert_ne!(a.hash, b.hash, "{:?} {:?}", a, b);
                }
            }
            prop_assert_eq!((roles[3].role.as_deref(), roles[3].content.as_str()), (None, r#"{"content":"x","role":1}"#));
            // (a message of no object is its text, of no role; a value of no list, none)
            let norole = messages(&serde_json::json!([{ "content": "hi" }]));
            prop_assert_eq!((norole[0].role.as_deref(), norole[0].content.as_str()), (None, r#"{"content":"hi"}"#));
            let bare = messages(&serde_json::json!(["hi"]));
            prop_assert_eq!((bare[0].role.as_deref(), bare[0].content.as_str()), (None, "\"hi\""));
            let none = messages(&serde_json::json!({"role": "user"}));
            prop_assert!(none.is_empty());
            prop_assert!(messages(&serde_json::Value::String("[oops".into())).is_empty());
            prop_assert_eq!(Kind::Hashes.of(&serde_json::json!([m(&role, &text)])), Some(Val::List(vec![hex(a[0].hash)])));
            prop_assert_eq!(hex(a[0].hash).len(), 32);
        }

        /// Why (E5): a messages file holds its rows as written, and one cut short is refused.
        #[test]
        fn a_messages_file_round_trips_and_a_cut_one_is_refused(rows in prop::collection::vec((any::<u128>(), prop::option::of("[a-z]{0,6}"), ".{0,40}", any::<i64>(), prop::option::of("[a-z0-9-]{0,8}")), 1..20), cut in any::<prop::sample::Index>()) {
            let rows: Vec<Message> = rows.into_iter().map(|(hash, role, content, first_seen_ns, conversation_id)| Message {
                hash, role, content, first_seen_ns, conversation_id,
            }).collect();
            let file = write_messages(&rows).unwrap();
            prop_assert_eq!(messages_of(Bytes::from(file.clone())).unwrap(), rows);
            let i = cut.index(file.len());
            prop_assert!(messages_of(Bytes::from(file[..i].to_vec())).is_err());
        }
    }

    proptest! {
        /// Why (E5): a checkpoint holds the table it was made of: a reader that starts from it
        /// finds the files, the removed ones, the watermarks, the partitions and the schema one
        /// that read every commit finds; one cut short is refused.
        #[test]
        fn a_checkpoint_reads_back_as_the_table_it_was_made_of(p in part(), adds in prop::collection::vec((0..i64::MAX as u64, any::<u64>(), any::<u64>()), 0..6), gone in prop::collection::vec(any::<bool>(), 6), txns in prop::collection::vec(("[a-z:]{1,6}", 0..i64::MAX as u64), 0..4), cut in any::<prop::sample::Index>()) {
            let l = layout(&p);
            let mut t = Table::default();
            t.apply(&encode(&first(&l))).unwrap();
            let mut actions: Vec<Action> = (adds.iter().enumerate()).map(|(n, &(size, accept, epoch))| add_of(&p, n, size, accept, epoch)).collect();
            actions.extend(txns.iter().map(|(app, v)| Action { txn: Some(Txn { app_id: app.clone(), version: *v, last_updated: None }), ..Default::default() }));
            if !actions.is_empty() {
                t.apply(&encode(&actions)).unwrap();
            }
            let removes: Vec<Action> = (0..adds.len()).filter(|&n| gone[n]).map(|n| Action {
                remove: Some(Remove { path: uri(&format!("{}/0-1-0-{n}_0.parquet", p.dir())), deletion_timestamp: n as u64, data_change: true }),
                ..Default::default()
            }).collect();
            if !removes.is_empty() {
                t.apply(&encode(&removes)).unwrap();
            }
            let bytes = checkpoint(&t).unwrap();
            let back = Table::of_checkpoint(Bytes::from(bytes.clone()), t.next - 1).unwrap();
            prop_assert_eq!(&back, &t);
            let i = cut.index(bytes.len());
            prop_assert!(Table::of_checkpoint(Bytes::from(bytes[..i].to_vec()), t.next - 1).is_err());
        }
    }

    proptest! {
        /// Why: a writer log's watermark is a `txn` of its own: no two logs share an `appId`,
        /// whatever `:` their names hold, or one's restart skips or repeats the other's rows.
        #[test]
        fn a_log_s_watermark_is_its_own(p in prop::collection::vec("[a:]{0,2}", 3), e in 0u64..2) {
            // (the same text, cut into a stream and a writer at another `:`)
            let log = |stream: String, writer: String| LogId { stream, writer, epoch: e };
            let a = log(p[0].clone(), format!("{}:{}", p[1], p[2]));
            let b = log(format!("{}:{}", p[0], p[1]), p[2].clone());
            prop_assert_eq!(app_id(&a) == app_id(&b), a == b);
        }

        /// Why (E2): a key's value from an event is its partition's directory. No value
        /// traverses (its directory is never `.` or `..` and holds no `/`), none collides with
        /// another (one value one directory, read back as it), with the overflow's or with
        /// Hive's null, and a hashed key is one of its buckets.
        #[test]
        fn a_key_value_s_directory_neither_traverses_nor_collides(a in ".{0,10}", b in ".{0,10}", n in 1u32..64) {
            let (da, db) = (key_dir(Some(&key_value(&a))), key_dir(Some(&key_value(&b))));
            for d in [&da, &db] {
                let seg = format!("k={d}");
                prop_assert!(!seg.contains('/') && seg != "." && seg != "..");
                prop_assert!(d != OTHER && d != NULL_DIR);
            }
            prop_assert_eq!(da == db, a == b);
            prop_assert_eq!(unescape(&da).unwrap(), key_value(&a));
            let k = KeyConfig { name: "k".into(), from: Source::DedupKey, hash: Some(n) };
            let v: u32 = k.value(a.as_bytes(), None).map_or(0, |v| v.parse().unwrap());
            prop_assert!(a.is_empty() || v < n);
        }

        /// Why (E2): a value is taken from where the config says: the dedup key, a JSON pointer
        /// into the payload, a stored span's attribute; a payload that is not JSON, or does not
        /// hold it, gives none (null), and a column takes it as its type or is null.
        #[test]
        fn a_value_is_taken_where_its_source_says_or_is_null(sym in "[A-Z]{1,5}", price in -1e6f64..1e6, n: i64, key in "[a-z]{0,4}") {
            let doc = serde_json::json!({"s": sym, "p": price, "n": n.to_string(), "attributes": {"service.name": sym}});
            let take = |s: Source| s.take(key.as_bytes(), Some(&doc));
            prop_assert_eq!(take(Source::Json("/s".into())), Some(sym.clone().into()));
            prop_assert_eq!(take(Source::Json("/none".into())), None);
            prop_assert_eq!(take(Source::DedupKey), (!key.is_empty()).then(|| key.clone().into()));
            prop_assert_eq!(Source::Json("/s".into()).take(b"", None), None);
            prop_assert_eq!(Kind::Double.of(&doc["p"]), Some(Val::Double(price)));
            prop_assert_eq!(Kind::Long.of(&doc["n"]), Some(Val::Long(n)), "a number in a string");
            prop_assert_eq!(Kind::Long.of(&doc["s"]), None);
            prop_assert_eq!(Kind::String.of(&doc["p"]), Some(Val::Str(doc["p"].to_string())));
            // (a map column: an object's members, each value as text, null as null; E4)
            let m = serde_json::json!({"a": sym, "b": n, "c": null, "d": {"e": 1}});
            let want = vec![("a".into(), Some(sym.clone())), ("b".into(), Some(n.to_string())), ("c".into(), None), ("d".into(), Some(r#"{"e":1}"#.into()))];
            prop_assert_eq!(Kind::Map.of(&m), Some(Val::Map(want)));
            prop_assert_eq!(Kind::Map.of(&doc["s"]), None);
            let k = KeyConfig { name: "k".into(), from: Source::Json("/s".into()), hash: None };
            prop_assert_eq!(k.value(b"", Some(&doc)), Some(sym));
        }
    }

    /// Why (E2): a value from a span the OTLP door stored is its attribute, by its key.
    #[cfg(feature = "agents")]
    #[test]
    fn a_span_s_attribute_is_taken_by_its_key() {
        let doc = serde_json::json!({"attributes": {"service.name": "api", "n": 3}});
        let take = |a: &str| Source::Otlp(a.into()).take(b"", Some(&doc));
        assert_eq!(take("service.name"), Some("api".into()));
        assert_eq!(take("none"), None);
        // (a span stored as version 3 holds the GenAI ones as fields of their own: taken by
        // their attribute's key all the same, E4)
        let v3 = serde_json::json!({"attributes": {"x": 1}, "requestModel": "gpt-5", "inputMessages": [], "inputTokens": 7});
        let take = |a: &str| Source::Otlp(a.into()).take(b"", Some(&v3));
        assert_eq!(take("gen_ai.request.model"), Some("gpt-5".into()));
        assert_eq!(take("gen_ai.usage.input_tokens"), Some(7.into()));
        assert_eq!(take("gen_ai.input.messages"), Some(serde_json::json!([])));
        assert_eq!(take("requestModel"), None);
        assert_eq!(take("x"), Some(1.into()));
    }

    /// Why (E2): names a column cannot take are refused at the start, and a table made with
    /// another key, hour or columns is refused by its metaData, never written otherwise.
    #[test]
    fn a_config_s_columns_are_checked_and_fixed_for_a_table() {
        // (E5's defaults, as the docs say them: a merge at 10 small files, a checkpoint every 10
        // commits)
        let d: ExportConfig =
            serde_json::from_value(serde_json::json!({"url": "memory:///"})).unwrap();
        assert_eq!((d.compact_files, d.checkpoint_interval), (10, 10));
        // (review of an earlier change: a list of hashes names rows of a messages table, otel_traces' own)
        #[cfg(feature = "agents")]
        {
            let mut h = d.clone();
            h.columns = vec![Column {
                name: "m".into(),
                from: Source::DedupKey,
                kind: Kind::Hashes,
            }];
            assert!(h.check().is_err());
        }
        let mut c = config(&Layout {
            key: Some("sym".into()),
            hour: false,
        });
        assert!(c.check().is_ok());
        for bad in ["dt", "payload", "9x", "Sym", "a-b", ""] {
            let mut d = c.clone();
            d.key.as_mut().unwrap().name = bad.into();
            assert!(d.check().is_err(), "{bad}");
        }
        c.columns.push(Column {
            name: "sym".into(),
            from: Source::DedupKey,
            kind: Kind::Long,
        });
        assert!(c.check().is_err(), "a name twice");
        c.columns[0].name = "price".into();
        c.key.as_mut().unwrap().hash = Some(0);
        assert!(c.check().is_err(), "no bucket");
        c.key.as_mut().unwrap().hash = Some(8);
        assert!(c.check().is_ok());
        assert!(
            c.schema_string()
                .contains(r#""name":"price","nullable":true,"type":"long""#)
        );
        for (kind, t) in [(Kind::String, "string"), (Kind::Double, "double")] {
            c.columns[0].kind = kind;
            let field = format!(r#""name":"price","nullable":true,"type":"{t}""#);
            assert!(c.schema_string().contains(&field), "{t}");
        }
        assert_eq!(c.layout().columns(), ["topic", "sym", "dt"]);
        assert!(Layout::of_columns(&["topic".into(), "payload".into(), "dt".into()]).is_err());
        let json = r#"{"url":"memory:///","key":{"name":"s","from":{"json":"/s"},"hash":4},"columns":[{"name":"p","from":"dedup_key","type":"double"}]}"#;
        let parsed: ExportConfig = serde_json::from_str(json).unwrap();
        assert_eq!(parsed.key.unwrap().from, Source::Json("/s".into()));
        assert_eq!(parsed.columns[0].kind, Kind::Double);
        assert_eq!(parsed.max_open_partitions, 1024);
        let d = (
            parsed.timeout_ms,
            parsed.interval_ms,
            parsed.target_file_bytes,
        );
        assert_eq!(d, (10_000, 5_000, 128 << 20), "the documented defaults");
        assert_eq!(
            (parsed.max_delay_ms, parsed.compact_grace_ms),
            (300_000, 60_000)
        );
        c.columns[0].name = "p_1".into();
        assert!(c.check().is_ok(), "digits and _ after the first");
        #[cfg(feature = "agents")]
        {
            let mut o = c.clone();
            o.kind = ExportKind::OtelTraces;
            assert!(
                o.preset().is_err(),
                "an otel_traces table's key and columns are its own"
            );
            let (mut o, mut fresh) = (
                config(&Layout {
                    key: None,
                    hour: false,
                }),
                None,
            );
            o.kind = ExportKind::OtelTraces;
            o.preset().unwrap();
            o.check().unwrap();
            fresh.get_or_insert(o.layout());
            assert_eq!(
                fresh.unwrap().columns(),
                ["topic", "service_name", "dt", "hr"]
            );
        }
        c.columns[0].from = Source::Json("price".into());
        assert!(c.check().is_err(), "a JSON pointer that is not one");
        c.columns[0].from = Source::Json("/price".into());
        c.key.as_mut().unwrap().from = Source::Json("sym".into());
        assert!(c.check().is_err(), "the key's too");
    }

    /// Why: a row's day and hour are its partition; the calendar is computed here, not taken
    /// from a library: the epoch, leap days, a century not a leap year and one that is.
    #[test]
    fn a_day_and_hour_are_the_calendar_s() {
        let us = |s: u64| s * 1_000_000;
        assert_eq!(day_hour(0), ("1970-01-01".into(), 0));
        assert_eq!(day_hour(us(951_782_400)), ("2000-02-29".into(), 0));
        assert_eq!(day_hour(us(951_868_799)), ("2000-02-29".into(), 23));
        assert_eq!(day_hour(us(4_107_542_400)), ("2100-03-01".into(), 0));
        assert_eq!(
            day_hour(us(1_796_428_800 + 3600 * 13)),
            ("2026-12-05".into(), 13)
        );
        assert_eq!(version_of("00000000000000000012.json"), Some(12));
        assert!(unescape("%41").is_err(), "a plain byte escaped");
        assert_eq!(key_value("_other"), "__other", "no value is the overflow's");
        assert_eq!(key_value("BTC"), "BTC");
        // (an empty value is null, as every engine reads an empty partition value)
        let k = KeyConfig {
            name: "k".into(),
            from: Source::Json("/s".into()),
            hash: None,
        };
        assert_eq!(k.value(b"", Some(&serde_json::json!({ "s": "" }))), None);
        let log = |s: &str, w: &str| LogId {
            stream: s.into(),
            writer: w.into(),
            epoch: 1,
        };
        assert_ne!(
            app_id(&log("x:y", "z")),
            app_id(&log("x", "y:z")),
            "one watermark a log"
        );
        let keyed = Layout {
            key: Some("k".into()),
            hour: false,
        };
        let path = |v: &str| format!("topic=s/k={v}/dt=2026-12-06/0.parquet");
        assert!(
            Part::of_path(&path("_x"), &keyed).is_err(),
            "a value no partition writes"
        );
        assert!(
            Part::of_path(&path("__x"), &keyed).is_ok()
                && Part::of_path(&path(OTHER), &keyed).is_ok()
        );
        assert!(unescape("%2F").is_ok());
        let p = Part {
            topic: "s".into(),
            key: Some(("k".into(), None)),
            dt: "2026-12-06".into(),
            hr: Some(7),
        };
        let v = |s: &str| Some(s.to_string());
        let want = [
            ("topic", v("s")),
            ("k", None),
            ("dt", v("2026-12-06")),
            ("hr", v("07")),
        ];
        assert_eq!(p.values(), want.map(|(k, v)| (k.to_string(), v)).into());
        let hourly = Layout {
            key: None,
            hour: true,
        };
        assert!(Part::of_path("topic=s/dt=2026-12-06/hr=07/0.parquet", &hourly).is_ok());
        for bad in [
            "hr=7/0.parquet",
            "hr=+1/0.parquet",
            "hr=24/0.parquet",
            "hr=07/0.parquet/1.parquet",
            "hr=07/0.txt",
            "hr=07/a%20.parquet",
        ] {
            let path = format!("topic=s/dt=2026-12-06/{bad}");
            assert!(Part::of_path(&path, &hourly).is_err(), "{bad}");
        }
        assert!(Layout::of_columns(&["x".into(), "dt".into()]).is_err());
        for bad in [
            "12.json",
            "0000000000000000001x.json",
            "00000000000000000012.crc",
        ] {
            assert_eq!(version_of(bad), None);
        }
    }

    /// Why: the window skips a copy of an id within it, by accept time, whichever came first;
    /// one a window apart is another event, and an id held from a log deleted since (its
    /// epoch below the floor) is no copy's.
    #[test]
    fn the_window_skips_a_copy_within_it_and_no_other() {
        let mut s = Seen::default();
        assert!(s.admit("s", b"k", (1, 0), 100, 10));
        assert!(!s.admit("s", b"k", (1, 0), 105, 10));
        assert!(
            !s.admit("s", b"k", (1, 0), 95, 10),
            "an earlier copy within it"
        );
        assert!(s.admit("t", b"k", (1, 0), 105, 10), "another stream's");
        assert!(
            s.admit("s", b"k", (2, 2), 106, 10),
            "the first's log deleted"
        );
        assert!(s.admit("s", b"k", (2, 2), 200, 10), "a window apart");
        // (a window apart exactly is apart, either way)
        let mut s = Seen::default();
        assert!(s.admit("s", b"k", (1, 0), 10, 10));
        assert!(s.admit("s", b"k", (1, 0), 0, 10), "a window before");
        // (every time of an id held: a copy of the older, read after the newer)
        let mut s = Seen::default();
        assert!(s.admit("s", b"k", (1, 0), 0, 10));
        assert!(s.admit("s", b"k", (1, 0), 20, 10));
        assert!(!s.admit("s", b"k", (1, 0), 9, 10), "a copy of the older");
        // (a sweep lets go of what is a window before its bound, and of nothing else)
        assert!(s.admit("s", b"j", (1, 0), 1, 10));
        s.sweep(10, 10);
        assert!(!s.admit("s", b"j", (1, 0), 5, 10), "kept");
        assert!(s.admit("s", b"k", (1, 0), 1, 10), "let go");
        s.sweep(100, 10);
        assert!(s.ids.is_empty());
    }
}

/// Model-based test of the export (the Export model in crates/models/src/export.rs) against a
/// reference that takes the same steps: a real node alone, appending to an export class keyed
/// events whose ids repeat within the window (the write path's dedup off, so the log holds
/// both), deleting the stream, an exporter whose commit fails after its files were put (the
/// model's Crash of the exporter: the files are orphans), the node restarted (its unsynced
/// tail and the exporter's memory gone) and passes. After every pass the table holds no row
/// twice, no id twice, no row of a deleted log, and only rows the reference holds; after a
/// last pass, exactly what the reference holds: every event not deleted, each id's first copy
/// once (the model's `Once`, `DedupOnce`, `DeletesPropagate`, `NoLoss`).
#[cfg(test)]
mod model_export {
    use super::*;
    use crate::node::{LocalNode, NodeConfig, StreamConfig};
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    enum Step {
        /// an event with key `k` (none: 0), `n` of them in a batch
        Append(u8, u8),
        Pass,
        Delete,
        FailCommit,
        Restart,
        /// E5: a pass whose compaction stops after its merged file is put (a crash
        /// mid-compaction), and the log's commits behind its checkpoint deleted
        FailCompact,
        Clean,
        /// a pass whose compaction a delete overtakes (`Faults::overtaken`): dropped
        Overtaken,
    }

    /// Why: a table's rows stay (Delta's log is the export's record): a batch a peer holds
    /// other bytes under, contested here (`LocalNode::contest`), is exported by no pass, nor
    /// what follows it in its log, until it is settled (the review of an earlier change, M2).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_contested_batch_is_exported_once_settled_and_not_before() {
        let (data, dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = LocalNode::open(config(data.path(), dir.path()))
            .await
            .unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let mut batches = vec![];
        for seq in 0..3u64 {
            let n = format!("{{\"n\":{seq}}}");
            let b = Batch::encode_keyed(&log, seq, &[(1_796_428_800_000_000, b"", n.as_bytes())])
                .unwrap();
            assert!(node.append(1, b.clone()).await.is_success());
            batches.push(Batch::parse(b).unwrap());
        }
        node.contest(&batches[1]);
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let seqs = |t: Vec<Event>| t.into_iter().map(|e| e.1).collect::<Vec<_>>();
        assert_eq!(seqs(table(dir.path()).await), [0]);
        node.settle(&batches[1].id);
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        assert_eq!(seqs(table(dir.path()).await), [0, 1, 2]);
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            4 => (0u8..4, 1u8..3).prop_map(|(k, n)| Step::Append(k, n)),
            3 => Just(Step::Pass),
            1 => Just(Step::Delete),
            1 => Just(Step::FailCommit),
            1 => Just(Step::Restart),
            1 => Just(Step::FailCompact),
            1 => Just(Step::Clean),
            1 => Just(Step::Overtaken),
        ]
    }

    fn config(data: &std::path::Path, table: &std::path::Path) -> NodeConfig {
        let mut c = NodeConfig::single(0, "a", data.into(), "tok".into());
        c.segment_size = 16 << 10;
        let x = serde_json::json!({
            "url": format!("file://{}", table.display()),
            // (what the model checks is what a pass writes, not its deadline: under `cargo
            // test` the binary's tests share `obj::BACKGROUND`, whose wait counts toward it, and
            // a loaded runner held a pass past 10 s, an earlier change/#854; only a hang lasts two minutes)
            "timeout_ms": 120_000,
            "max_delay_ms": 0,
            "dedup_window_ms": 3_600_000,
            "compact_grace_ms": 0,
            "key": { "name": "k", "from": "dedup_key" },
            "columns": [{ "name": "n", "from": { "json": "/n" }, "type": "long" }],
            "max_open_partitions": 1,
            "compact_files": 2,
            "checkpoint_interval": 2,
        });
        c.export = Some(serde_json::from_value(x).unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        c.streams.insert("s".into(), class);
        c
    }

    /// The table's live files, a partition's directory each (E5: what compaction leaves).
    async fn files_by_partition(dir: &std::path::Path) -> BTreeMap<String, usize> {
        let x = Exporter::open(
            &serde_json::from_value(
                serde_json::json!({ "url": format!("file://{}", dir.display()) }),
            )
            .unwrap(),
        )
        .unwrap();
        let mut out = BTreeMap::new();
        for p in x.read_log_table(&x.prefix).await.unwrap().files.keys() {
            *out.entry(p.rsplit_once('/').unwrap().0.to_string())
                .or_default() += 1;
        }
        out
    }

    /// The Delta log's commits at or below its last checkpoint deleted, as Delta's log
    /// cleanup does: a reader must start from the checkpoint (E5).
    fn clean_log(dir: &std::path::Path) {
        let log = dir.join("_delta_log");
        let Ok(last) = std::fs::read(log.join("_last_checkpoint")) else {
            return;
        };
        let v = serde_json::from_slice::<serde_json::Value>(&last).unwrap()["version"]
            .as_u64()
            .unwrap();
        for e in std::fs::read_dir(&log).unwrap() {
            let name = e.unwrap().file_name().into_string().unwrap();
            if version_of(&name).is_some_and(|n| n <= v) {
                std::fs::remove_file(log.join(name)).unwrap();
            }
        }
    }

    /// The reference: each event appended, by epoch, sequence, key and payload.
    type Event = (u64, u64, Vec<u8>, Vec<u8>);

    fn want(sent: &[Event], floor: u64) -> Vec<Event> {
        let mut ids = std::collections::HashSet::new();
        let live = sent.iter().filter(|e| e.0 >= floor);
        let mut out: Vec<Event> = live
            .filter(|e| e.2.is_empty() || ids.insert(e.2.clone()))
            .cloned()
            .collect();
        out.sort();
        out
    }

    async fn table(dir: &std::path::Path) -> Vec<Event> {
        let rows = scan(&format!("file://{}", dir.display())).await.unwrap();
        // (E2: each row's column is its payload's `n`, and its partition its key's value (null
        // for none), or the overflow's past one key partition a commit)
        for (p, r) in &rows {
            let doc: serde_json::Value = serde_json::from_slice(&r.payload).unwrap();
            assert_eq!(r.cols, vec![doc["n"].as_i64().map(Val::Long)]);
            let v = p.key.as_ref().unwrap().1.clone();
            let own = (!r.key.is_empty()).then(|| key_value(&String::from_utf8_lossy(&r.key)));
            // (null is a partition too: past the cap, a row with no key goes to the overflow)
            let over = v.as_deref() == Some(OTHER);
            assert!(v == own || over, "{p:?} {r:?}");
        }
        let mut got: Vec<Event> = rows
            .into_iter()
            .map(|(_, r)| (r.epoch, r.seq, r.key, r.payload))
            .collect();
        got.sort();
        got
    }

    async fn run(steps: Vec<Step>) {
        let (data, dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut node = LocalNode::open(config(data.path(), dir.path()))
            .await
            .unwrap();
        let (mut sent, mut epoch, mut seq, mut floor, mut n) = (vec![], 1u64, 0u64, 0u64, 0u32);
        let now = || crate::store::now_ms();
        for s in steps {
            match s {
                Step::Append(k, count) => {
                    let log = LogId {
                        stream: "s".into(),
                        writer: "w".into(),
                        epoch,
                    };
                    let events: Vec<(u64, Vec<u8>, Vec<u8>)> = (0..count)
                        .map(|_| {
                            n += 1;
                            let key = if k == 0 { vec![] } else { vec![b'k', b'0' + k] };
                            (
                                1_796_428_800_000_000 + n as u64,
                                key,
                                format!("{{\"n\":{n}}}").into_bytes(),
                            )
                        })
                        .collect();
                    let refs: Vec<(u64, &[u8], &[u8])> =
                        events.iter().map(|e| (e.0, &e.1[..], &e.2[..])).collect();
                    let b = Batch::encode_keyed(&log, seq, &refs).unwrap();
                    assert!(node.append(1, b).await.is_success());
                    for (i, e) in events.into_iter().enumerate() {
                        sent.push((epoch, seq + i as u64, e.1, e.2));
                    }
                    seq += count as u64;
                }
                Step::Pass => {
                    node.export_pass_at(now()).await.unwrap();
                    let got = table(dir.path()).await;
                    let want = want(&sent, floor);
                    let mut ids = std::collections::HashSet::new();
                    for e in &got {
                        assert!(want.contains(e), "{e:?} not of {want:?}");
                        assert!(e.2.is_empty() || ids.insert(e.2.clone()), "{e:?} twice");
                    }
                    assert!(got.windows(2).all(|w| w[0] != w[1]), "a row twice");
                    // (E5: a partition's small files merged, the pass's own among them)
                    let files = files_by_partition(dir.path()).await;
                    assert!(files.values().all(|&n| n <= 1), "{files:?}");
                }
                Step::FailCompact => {
                    let x = node.exporter.as_ref().unwrap();
                    x.faults.lock().fail_compact = true;
                    let _ = node.export_pass_at(now()).await;
                    x.faults.lock().fail_compact = false;
                }
                Step::Clean => clean_log(dir.path()),
                Step::Overtaken => {
                    let x = node.exporter.as_ref().unwrap();
                    x.faults.lock().overtaken = 1;
                    node.export_pass_at(now()).await.unwrap();
                    x.faults.lock().overtaken = 0;
                }
                Step::Delete => {
                    let f = node.delete_stream("s").await.unwrap();
                    if f > 0 {
                        (floor, epoch, seq) = (f, f, 0);
                    }
                }
                Step::FailCommit => {
                    let x = node.exporter.as_ref().unwrap();
                    x.faults.lock().fail_commit = true;
                    let _ = node.export_pass_at(now()).await;
                    x.faults.lock().fail_commit = false;
                }
                Step::Restart => {
                    drop(node);
                    node = LocalNode::open(config(data.path(), dir.path()))
                        .await
                        .unwrap();
                }
            }
        }
        node.export_pass_at(now()).await.unwrap();
        assert_eq!(table(dir.path()).await, want(&sent, floor));
        // a deleted stream's files leave the store too (their grace is 0 here)
        node.export_pass_at(now()).await.unwrap();
        let files = walk(dir.path());
        let mut live = 0;
        let t = Exporter::open(&config(data.path(), dir.path()).export.unwrap()).unwrap();
        for p in t.read_log_table(&t.prefix).await.unwrap().files.keys() {
            assert!(
                files.iter().any(|f| f.ends_with(p.as_str())),
                "{p} not in the store"
            );
            live += 1;
        }
        let parquet = files
            .iter()
            .filter(|f| f.ends_with(".parquet") && !f.contains("_delta_log"))
            .count();
        assert!(parquet >= live);
        // (E5: a checkpoint every 2 commits, and the last named)
        let t = t.read_log_table(&t.prefix).await.unwrap();
        let last = std::fs::read(dir.path().join("_delta_log/_last_checkpoint"));
        assert_eq!(last.is_ok(), t.next > 2, "version {}", t.next - 1);
        // (each checkpoint at a multiple of 2, and the last named with its actions' count)
        let log = dir.path().join("_delta_log");
        for e in std::fs::read_dir(&log).unwrap() {
            let name = e.unwrap().file_name().into_string().unwrap();
            if let Some(v) = name.strip_suffix(".checkpoint.parquet") {
                assert_eq!(v.parse::<u64>().unwrap() % 2, 0, "{name}");
            }
        }
        if let Ok(last) = last {
            use parquet::file::reader::{FileReader, SerializedFileReader};
            let last: serde_json::Value = serde_json::from_slice(&last).unwrap();
            let v = last["version"].as_u64().unwrap();
            let cp = std::fs::read(log.join(format!("{v:020}.checkpoint.parquet"))).unwrap();
            let rows = SerializedFileReader::new(Bytes::from(cp.clone()))
                .unwrap()
                .metadata()
                .file_metadata()
                .num_rows();
            assert_eq!(last["size"].as_i64(), Some(rows));
            // (review of an earlier change: no tombstone past its grace, 0 here, in a checkpoint)
            let at = Table::of_checkpoint(Bytes::from(cp), v).unwrap();
            assert!(at.removed.is_empty(), "{v}: {:?}", at.removed);
        }
        // (and none held once its file is deleted: the table's tombstones stay bounded)
        let x = node.exporter.as_ref().unwrap();
        assert!(x.root().await.table.as_ref().unwrap().removed.is_empty());
        // (review of an earlier change: a _last_checkpoint that names a checkpoint not there, as a writer of
        // an older version leaves it, is passed over for the newest there)
        std::fs::write(log.join("_last_checkpoint"), br#"{"version":1,"size":2}"#).unwrap();
        let again = Exporter::open(&config(data.path(), dir.path()).export.unwrap()).unwrap();
        assert_eq!(again.read_log_table(&again.prefix).await.unwrap(), t);
    }

    /// Why (audit §7.2; the diff's mutants): the export's PUTs are the node's background
    /// uploads too, and wait their turn under the object store's upload limit with the packs'
    /// (`obj::Uploads`, one a node): a large export cannot take ingest's network either.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_export_s_puts_go_through_the_node_s_upload_limit() {
        let (data, table, store) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let mut c = NodeConfig::single(0, "a", data.path().into(), "tok".into());
        c.segment_size = 64 << 10;
        let o = serde_json::json!({
            "url": format!("file://{}", store.path().display()),
            "upload_bytes_per_sec": 1_000_000_000u64,
        });
        c.object_store = Some(serde_json::from_value(o).unwrap());
        let x = serde_json::json!({
            "url": format!("file://{}", table.path().display()),
            "max_delay_ms": 0, "interval_ms": 60_000,
        });
        c.export = Some(serde_json::from_value(x).unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        c.streams.insert("s".into(), class);
        let node = LocalNode::open(c).await.unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(1, &b"e"[..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        let u = node
            .uploader
            .as_ref()
            .unwrap()
            .packer
            .uploads
            .clone()
            .unwrap();
        assert_eq!(u.bytes.load(Relaxed), 0);
        // (an export pass alone: no pack is put)
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        assert!(u.bytes.load(Relaxed) > 0, "the export's PUTs counted");
    }

    /// Why (E5, mutants): compaction merges a partition's small files only up to
    /// `target_file_bytes` of them (eight files of a kilobyte's event each are not one file at a
    /// target of 6000 bytes, and none grows past it), and keeps the rows of a class with remote
    /// retention that are within it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_merge_stops_at_the_target_size_and_keeps_rows_within_retention() {
        let (data, table, store) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let class = StreamConfig {
            export: true,
            tier: true,
            retention_ms: Some(3_600_000),
            remote_retention_ms: Some(3_600_000),
            ..Default::default()
        };
        let more = serde_json::json!({ "compact_files": 2, "compact_grace_ms": 0, "target_file_bytes": 6000 });
        let node = open_with(
            data.path(),
            table.path(),
            Some(store.path()),
            &[("s", class)],
            more,
        )
        .await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let url = format!("file://{}", table.path().display());
        for seq in 0..8u64 {
            let e: Vec<u8> = (0..1000).map(|_| rand::random::<u8>()).collect();
            let b = Batch::encode(&log, seq, &[(seq + 1, &e[..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
        }
        let x = Exporter::open(&serde_json::from_value(serde_json::json!({ "url": url })).unwrap())
            .unwrap();
        let t = x.read_log_table(&x.prefix).await.unwrap();
        let sizes: Vec<u64> = t.files.values().map(|f| f.size).collect();
        // (a file of one event is 2,588 bytes: two merge, a third would pass the target)
        assert!(
            t.files.len() > 1 && t.files.len() < 8,
            "merged up to the target: {sizes:?}"
        );
        assert!(
            sizes.iter().all(|&s| s <= 6000),
            "no merge past the target: {sizes:?}"
        );
        let mut seqs: Vec<u64> = scan(&url).await.unwrap().iter().map(|r| r.1.seq).collect();
        seqs.sort();
        assert_eq!(
            seqs,
            (0..8).collect::<Vec<_>>(),
            "each row once, none expired"
        );
        // (deleted, then compacted before a commit removes the files: the merge drops every
        // row, its removes a change of the data)
        node.deleted("s", 2, crate::store::now_ms());
        {
            let x = node.exporter.as_ref().unwrap();
            let mut states = x.state.lock().await;
            let st = states.get_mut("_").unwrap();
            let picked: Vec<(String, File)> = (st.table.as_ref().unwrap().files.iter())
                .take(2)
                .map(|(p, f)| (p.clone(), f.clone()))
                .collect();
            let dir = picked[0].0.rsplit_once('/').unwrap().0.to_string();
            x.merge(&node, st, false, &dir, picked, crate::store::now_ms())
                .await
                .unwrap();
        }
        assert!(
            scan(&url).await.unwrap().len() < 8,
            "a merge dropped deleted rows"
        );
    }

    /// A node of `classes` exporting to `table` (and with an object store at `store`).
    async fn open_with(
        data: &std::path::Path,
        table: &std::path::Path,
        store: Option<&std::path::Path>,
        classes: &[(&str, StreamConfig)],
        more: serde_json::Value,
    ) -> Arc<LocalNode> {
        let mut c = NodeConfig::single(0, "a", data.into(), "tok".into());
        c.segment_size = 64 << 10;
        if let Some(store) = store {
            let o = serde_json::json!({ "url": format!("file://{}", store.display()) });
            c.object_store = Some(serde_json::from_value(o).unwrap());
        }
        let mut x = serde_json::json!({
            "url": format!("file://{}", table.display()),
            "max_delay_ms": 0,
            "interval_ms": 60_000,
        });
        for (k, v) in more.as_object().into_iter().flatten() {
            x[k] = v.clone();
        }
        c.export = Some(serde_json::from_value(x).unwrap());
        for (k, class) in classes {
            c.streams.insert(k.to_string(), class.clone());
        }
        LocalNode::open(c).await.unwrap()
    }

    const AGE: u64 = 60_000;

    /// Why: a `tier: true` trace-codec class's events past the watermark that left the disk
    /// are read from `PCAP` (the model's `read_cold`), and decoded: an exporter restarted
    /// inside a chain goes back to its reset for the decoder and writes each event once, from
    /// its watermark on, as its producer sent it.
    #[cfg(feature = "agents")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tier_session_left_the_disk_exports_from_the_store_from_its_reset() {
        use crate::extents::{Encoder, Extents};
        let (data, table, store) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let class = StreamConfig {
            retention_ms: Some(AGE),
            extents: true,
            tier: true,
            export: true,
            ..Default::default()
        };
        let classes = [("acme/*", class)];
        let open = || {
            open_with(
                data.path(),
                table.path(),
                Some(store.path()),
                &classes,
                serde_json::json!({}),
            )
        };
        let node = open().await;
        let log = LogId {
            stream: "acme/s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let mut enc = Encoder::new(Extents {
            reset_events: 5,
            ..Default::default()
        });
        let mut sent = vec![];
        let mut append = async |node: &Arc<LocalNode>, seqs: std::ops::Range<u64>| {
            for seq in seqs {
                let event = format!(
                    "{{\"call\":{seq},\"messages\":\"{}\"}}",
                    "x".repeat(seq as usize * 40)
                )
                .into_bytes();
                let stored = enc.encode(seq, &event).unwrap();
                let chunk: Vec<_> =
                    crate::chunks::chunks(&stored, crate::chunks::CHUNK_BYTES).collect();
                let b = Batch::encode(&log, seq, &[(seq + 1, &chunk[0][..])]).unwrap();
                assert!(node.append(1, b).await.is_success());
                sent.push(event);
            }
        };
        // (passes inside a chain: the second reads on from where the first left the decoder)
        append(&node, 0..7).await;
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        append(&node, 7..9).await;
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        append(&node, 9..12).await;
        node.upload_pass().await.unwrap();
        node.apply_retention_at(crate::store::now_ms() + 2 * AGE)
            .await
            .unwrap();
        assert!(node.store.trimmed(&log, 11), "off the disk");
        drop(node);
        let node = open().await;
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let url = format!("file://{}", table.path().display());
        let mut rows: Vec<Row> = scan(&url).await.unwrap().into_iter().map(|r| r.1).collect();
        rows.sort_by_key(|r| r.seq);
        let got: Vec<(u64, Vec<u8>)> = rows.into_iter().map(|r| (r.seq, r.payload)).collect();
        let want: Vec<(u64, Vec<u8>)> = sent
            .into_iter()
            .enumerate()
            .map(|(i, e)| (i as u64, e))
            .collect();
        assert!(
            got == want,
            "each event once, decoded: {:?}",
            got.iter().map(|g| g.0).collect::<Vec<_>>()
        );
        assert_eq!(
            node.exporter.as_ref().unwrap().stats.skipped.load(Relaxed),
            0
        );
    }

    /// Why: a `tier: false` class's sequences that local retention took before the export read
    /// them are not in the table, and are counted (the model's `count_skipped`), and what
    /// follows them is exported.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_class_trimmed_before_it_exports_counts_what_it_skipped() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            retention_ms: Some(AGE),
            export: true,
            ..Default::default()
        };
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("s", class)],
            serde_json::json!({}),
        )
        .await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        // (the first exported, its watermark 1: what retention takes past it is skipped)
        for seq in 0..4u64 {
            let b = Batch::encode(&log, seq, &[(seq, b"x")]).unwrap();
            assert!(node.append(1, b).await.is_success());
            if seq == 0 {
                node.export_pass_at(crate::store::now_ms()).await.unwrap();
            }
        }
        node.apply_retention_at(crate::store::now_ms() + 2 * AGE)
            .await
            .unwrap();
        let trimmed = (1..4).filter(|&s| node.store.trimmed(&log, s)).count() as u64;
        assert!(trimmed > 0, "retention took some of it");
        let b = Batch::encode(&log, 4, &[(4, b"y")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let x = node.exporter.as_ref().unwrap();
        assert_eq!(x.stats.skipped.load(Relaxed), trimmed);
        let rows = scan(&format!("file://{}", table.path().display()))
            .await
            .unwrap();
        let seqs: Vec<u64> = rows.iter().map(|r| r.1.seq).collect();
        assert!(
            seqs.contains(&0) && seqs.contains(&4) && seqs.len() as u64 == 5 - trimmed,
            "{seqs:?}"
        );
    }

    /// Why: a node exports by passes of its own (`until_fault`), says so in `/metrics`, and a
    /// commit whose version another writer took (the model's `create`) reads the other's commit
    /// and commits at the next version (ExportShared's `rebase`); one that moved a log this
    /// node read is refused (`txn_check`), and the next pass reads the table again. A
    /// class to export on a node with no export is refused at the start; a node with none
    /// exports nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_exports_by_itself_and_a_version_taken_is_read_again() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("s", class.clone())],
            serde_json::json!({ "interval_ms": 10 }),
        )
        .await;
        let runs = node.clone();
        let task = tokio::spawn(async move { runs.until_fault().await });
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(0, b"a")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        let url = format!("file://{}", table.path().display());
        let deadline = crate::clock::now() + Duration::from_secs(20);
        while scan(&url).await.map_or(0, |r| r.len()) < 1 {
            assert!(crate::clock::now() < deadline, "no pass exported it");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let m = node.metrics();
        for series in [
            "icecore_export_rows_total 1",
            "icecore_export_commits_total",
            "icecore_export_lag_seconds",
            "icecore_export_skipped_total 0",
        ] {
            assert!(m.contains(series), "{series} in {m}");
        }
        // a pass of its own that fails is said, and the next goes on (`until_fault`)
        let x = node.exporter.as_ref().unwrap();
        x.faults.lock().fail_commit = true;
        let b = Batch::encode(&log, 1, &[(1, b"b")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        while x.stats.failures.load(Relaxed) == 0 {
            assert!(crate::clock::now() < deadline, "no pass failed");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        while scan(&url).await.map_or(0, |r| r.len()) < 2 {
            assert!(
                crate::clock::now() < deadline,
                "no pass after it exported it"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        task.abort();
        let _ = task.await;
        // (another node, whose passes are the test's alone: `until_fault`'s run on)
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let url = format!("file://{}", table.path().display());
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("s", class.clone())],
            serde_json::json!({}),
        )
        .await;
        let b = Batch::encode(&log, 0, &[(0, b"a")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        // another writer takes the next version
        let x = node.exporter.as_ref().unwrap();
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let next = x.root().await.table.as_ref().unwrap().next;
        let theirs = encode(&[Action {
            txn: Some(Txn {
                app_id: "theirs".into(),
                version: 7,
                last_updated: None,
            }),
            ..Default::default()
        }]);
        std::fs::write(
            table.path().join(format!("_delta_log/{next:020}.json")),
            &theirs,
        )
        .unwrap();
        let b = Batch::encode(&log, 1, &[(1, b"b")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        // (a batch waits for a pass: the lag says how long)
        tokio::time::sleep(Duration::from_millis(5)).await;
        let m = node.metrics();
        let lag = m
            .lines()
            .find(|l| l.starts_with("icecore_export_lag_seconds "));
        let lag: f64 = lag.unwrap().split(' ').nth(1).unwrap().parse().unwrap();
        assert!(lag > 0.0, "{m}");
        // (caught up: the version after theirs, and no pass failed)
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let rows = scan(&url).await.unwrap();
        let mut seqs: Vec<u64> = rows.iter().map(|r| r.1.seq).collect();
        seqs.sort();
        assert_eq!(seqs, [0, 1]);
        assert_eq!(
            x.root().await.table.as_ref().unwrap().txns.get("theirs"),
            Some(&7)
        );
        assert_eq!(x.stats.failures.load(Relaxed), 0);
        // a version that moved the watermark of a log this node read (another node exported
        // it meanwhile): what it read goes, and the table is read again
        let b = Batch::encode(&log, 2, &[(2, b"c")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        let next = x.root().await.table.as_ref().unwrap().next;
        let moved = encode(&[Action {
            txn: Some(Txn {
                app_id: app_id(&log),
                version: 3,
                last_updated: None,
            }),
            ..Default::default()
        }]);
        let at = table.path().join(format!("_delta_log/{next:020}.json"));
        std::fs::write(at, &moved).unwrap();
        let e = node
            .export_pass_at(crate::store::now_ms())
            .await
            .unwrap_err();
        assert!(format!("{e:#}").contains("another node"), "{e:#}");
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        assert_eq!(scan(&url).await.unwrap().len(), 2, "seq 2 is the other's");
        assert_eq!(x.stats.failures.load(Relaxed), 1);
        drop(node);
        // refusals, and a node with none
        let other = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", other.path().into(), "tok".into());
        c.streams.insert("s".into(), class);
        let e = LocalNode::open(c.clone()).await.err().unwrap();
        assert!(format!("{e:#}").contains("export"), "{e:#}");
        c.streams.clear();
        let plain = LocalNode::open(c).await.unwrap();
        plain.export_pass_at(crate::store::now_ms()).await.unwrap();
        assert!(!plain.metrics().contains("icecore_export_"));
    }

    /// Why: with `remote_retention_ms`, a file goes from the table once its newest row is past
    /// it (the model's `expire`, `file_level`), and no row already past it is written.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_file_past_remote_retention_leaves_the_table_whole() {
        let (data, table, store) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let class = StreamConfig {
            retention_ms: Some(AGE),
            tier: true,
            remote_retention_ms: Some(1000),
            export: true,
            ..Default::default()
        };
        let node = open_with(
            data.path(),
            table.path(),
            Some(store.path()),
            &[("s", class)],
            serde_json::json!({}),
        )
        .await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let url = format!("file://{}", table.path().display());
        for seq in 0..2u64 {
            let b = Batch::encode(&log, seq, &[(seq + 1, b"x")]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        let now = crate::store::now_ms();
        node.export_pass_at(now).await.unwrap();
        assert_eq!(scan(&url).await.unwrap().len(), 2);
        let x = node.exporter.as_ref().unwrap();
        {
            let st = x.root().await;
            let t = st.table.as_ref().unwrap();
            let edge = t.files.values().map(|f| f.max_accept_ms).max().unwrap() + 1000;
            assert!(
                x.follow(&node, t, edge).is_empty(),
                "at its retention, kept"
            );
            assert_eq!(x.follow(&node, t, edge + 1).len(), 1);
        }
        let b = Batch::encode(&log, 2, &[(3, b"x")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        // (a minute on: the file's newest row is past retention, and so is the new row)
        node.export_pass_at(now + 60_000).await.unwrap();
        assert!(scan(&url).await.unwrap().is_empty());
        let files = || {
            let all = walk(table.path());
            all.into_iter().filter(|f| f.ends_with(".parquet")).count()
        };
        assert_eq!(files(), 1, "removed, kept for compact_grace_ms");
        node.export_pass_at(now + 120_000).await.unwrap();
        assert_eq!(files(), 0, "then deleted");
        assert_eq!(x.stats.removed.load(Relaxed), 1);
        let st = x.root().await;
        let wm = st.table.as_ref().unwrap().txns.get(&app_id(&log)).copied();
        assert_eq!(wm, Some(3), "the watermark past it");
    }

    /// Why: a restart indexes the ids of the files within the window of the table's newest
    /// (the model's `rebuild`), and reads no older one: a copy of an id of a file within it
    /// is skipped, and one of an id only an older file holds is not.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_restart_indexes_the_files_of_the_window_alone() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let window = serde_json::json!({ "dedup_window_ms": 1500 });
        let node = open_with(data.path(), table.path(), None, &[("s", class)], window).await;
        let x = node.exporter.as_ref().unwrap();
        // (two files of the table, their rows accepted at 0 and at 10 s: by their names, as
        // the files' tags say; the window of the newest reaches back 1.5 s)
        let mut t = Table::default();
        // (the old file read after the new one, were it read: its id would be held beside)
        for (key, accept, name) in [(&b"old"[..], 0u64, "b"), (b"new", 10_000, "a")] {
            let row = Row {
                key: key.to_vec(),
                ..row(
                    &LogId {
                        stream: "s".into(),
                        writer: "w".into(),
                        epoch: 1,
                    },
                    0,
                    1,
                    accept,
                    vec![],
                    vec![],
                )
            };
            let path = format!("topic=s/dt=1970-01-01/{name}.parquet");
            let bytes = write_rows(&[row], &[], 1).unwrap();
            let file = File {
                topic: "s".into(),
                size: bytes.len() as u64,
                max_accept_ms: accept,
                max_epoch: 1,
            };
            std::fs::create_dir_all(table.path().join("topic=s/dt=1970-01-01")).unwrap();
            std::fs::write(table.path().join(&path), bytes).unwrap();
            t.files.insert(path, file);
        }
        let mut st = State {
            prefix: x.prefix.clone(),
            ..Default::default()
        };
        x.rebuild(&node, &t, &mut st).await.unwrap();
        assert_eq!(st.seen.ids.len(), 1, "the old file is not read");
        let w = 1500;
        assert!(
            !st.seen.admit("s", b"new", (1, 0), 10_100, w),
            "new's copy: within"
        );
        assert!(
            st.seen.admit("s", b"old", (1, 0), 10_100, w),
            "old was never indexed"
        );
    }

    /// Why: a trace-codec event that does not decode is passed over to its log's next reset,
    /// and said; the events from there on are exported as sent.
    /// Why (review of an earlier change's CI): the gateway stores every event it writes encoded, whatever
    /// its stream's class says; a class without `extents` exported their bytes. A log whose
    /// events say they are encoded (`encoded`) is decoded, and a raw log's event that merely
    /// begins like one is exported as it is.
    #[cfg(feature = "agents")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_class_without_extents_exports_the_events_the_gateway_stored_encoded() {
        use crate::extents::{Encoder, Extents};
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("acme/*", class)],
            serde_json::json!({}),
        )
        .await;
        let log = |writer: &str| LogId {
            stream: "acme/s".into(),
            writer: writer.into(),
            epoch: 1,
        };
        let mut enc = Encoder::new(Extents::default());
        let mut want = vec![];
        for seq in 0..3u64 {
            let event =
                format!("{{\"call\":{seq},\"so far\":\"{}\"}}", "x".repeat(64)).into_bytes();
            let stored = enc.encode(seq, &event).unwrap();
            let chunk = crate::chunks::chunks(&stored, crate::chunks::CHUNK_BYTES)
                .next()
                .unwrap()
                .to_vec();
            let b = Batch::encode(&log("gateway"), seq, &[(seq + 1, &chunk[..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
            want.push(("gateway".to_string(), event));
        }
        let raw = vec![0, crate::extents::VERSION, 0, 1, 2, 3, 4, 5];
        let b = Batch::encode(&log("raw"), 0, &[(1, &raw[..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        want.push(("raw".to_string(), raw));
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let rows = scan(&format!("file://{}", table.path().display()))
            .await
            .unwrap();
        let mut got: Vec<_> = (rows.into_iter())
            .map(|r| ((r.1.writer.clone(), r.1.seq), r.1.payload))
            .collect();
        got.sort();
        let got: Vec<(String, Vec<u8>)> = got.into_iter().map(|((w, _), p)| (w, p)).collect();
        assert!(got == want, "{got:?}");
    }

    #[cfg(feature = "agents")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_trace_codec_event_that_does_not_decode_is_passed_over() {
        use crate::extents::{Encoder, Extents};
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            retention_ms: Some(AGE),
            extents: true,
            export: true,
            ..Default::default()
        };
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("acme/*", class)],
            serde_json::json!({}),
        )
        .await;
        let log = LogId {
            stream: "acme/s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let mut enc = Encoder::new(Extents::default());
        let mut sent = vec![];
        for seq in 0..3u64 {
            let event = format!("{{\"call\":{seq}}}").into_bytes();
            let stored = enc.encode(seq, &event).unwrap();
            let mut chunk: Vec<u8> = crate::chunks::chunks(&stored, crate::chunks::CHUNK_BYTES)
                .next()
                .unwrap()
                .to_vec();
            if seq == 0 {
                chunk[1] = 9; // (a codec version no reader knows)
                enc = Encoder::new(Extents::default());
            } else {
                sent.push(event);
            }
            let b = Batch::encode(&log, seq, &[(seq + 1, &chunk[..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let rows = scan(&format!("file://{}", table.path().display()))
            .await
            .unwrap();
        let mut got: Vec<(u64, Vec<u8>)> =
            rows.into_iter().map(|r| (r.1.seq, r.1.payload)).collect();
        got.sort();
        let got: Vec<Vec<u8>> = got.into_iter().map(|g| g.1).collect();
        assert!(got == sent, "{} rows", got.len());
    }

    /// Why: a commit the store refuses (not a version taken: its own error) fails the pass,
    /// which forgets what it read; once the store takes commits again, the table holds every
    /// row once (the file put before the refusal an orphan).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_commit_the_store_refuses_is_made_again_once_it_takes_it() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("s", class)],
            serde_json::json!({}),
        )
        .await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(0, b"a")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        // (the log's directory a file: a commit's PUT fails, as a store that refuses it)
        let (dir, aside) = (table.path().join("_delta_log"), table.path().join("aside"));
        std::fs::rename(&dir, &aside).unwrap();
        std::fs::write(&dir, b"not a directory").unwrap();
        let b = Batch::encode(&log, 1, &[(1, b"b")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        let e = node
            .export_pass_at(crate::store::now_ms())
            .await
            .unwrap_err();
        assert!(!format!("{e:#}").contains("taken"), "{e:#}");
        let files = || -> std::collections::BTreeMap<String, Vec<u8>> {
            let all = walk(table.path())
                .into_iter()
                .filter(|f| f.ends_with(".parquet"));
            all.map(|f| (f.clone(), std::fs::read(f).unwrap()))
                .collect()
        };
        let orphaned = files();
        std::fs::remove_file(&dir).unwrap();
        std::fs::rename(&aside, &dir).unwrap();
        // (an event of the same time: the file's times are the orphan's)
        let b = Batch::encode(&log, 2, &[(1, b"c")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let rows = scan(&format!("file://{}", table.path().display()))
            .await
            .unwrap();
        let mut seqs: Vec<u64> = rows.iter().map(|r| r.1.seq).collect();
        seqs.sort();
        assert_eq!(seqs, [0, 1, 2]);
        // (the commit made again, at the same version, a superset, puts a file of its own: the
        // orphan, which a late commit of the first attempt may still name, is as it was put)
        let now = files();
        assert!(
            orphaned.iter().all(|(f, b)| now.get(f) == Some(b)),
            "an orphan rewritten"
        );
        assert_eq!(now.len(), orphaned.len() + 1);
    }

    /// Why: a tier log that left the disk, and whose chunks remote retention took from the
    /// store before it was exported, has nothing to read anywhere: the pass ends there,
    /// exports nothing of it and fails nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tier_log_gone_from_disk_and_store_exports_nothing_and_fails_nothing() {
        let (data, table, store) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let class = StreamConfig {
            retention_ms: Some(AGE),
            tier: true,
            remote_retention_ms: Some(1000),
            export: true,
            ..Default::default()
        };
        let classes = [("s", class)];
        let open = || {
            open_with(
                data.path(),
                table.path(),
                Some(store.path()),
                &classes,
                serde_json::json!({}),
            )
        };
        let node = open().await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        for seq in 0..2u64 {
            let b = Batch::encode(&log, seq, &[(seq + 1, b"x")]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        let now = crate::store::now_ms();
        node.upload_pass_at(now).await.unwrap();
        node.apply_retention_at(now + 2 * AGE).await.unwrap();
        node.upload_pass_at(now + 2 * AGE).await.unwrap();
        assert!(node.store.trimmed(&log, 1), "off the disk");
        drop(node);
        let node = open().await;
        node.export_pass_at(now + 2 * AGE).await.unwrap();
        let rows = scan(&format!("file://{}", table.path().display()))
            .await
            .unwrap();
        assert!(rows.is_empty());
        // (its start unknown after the restart: nothing counted as skipped either)
        assert_eq!(
            node.exporter.as_ref().unwrap().stats.skipped.load(Relaxed),
            0
        );
    }

    /// Why: a commit with nothing to say (no file, no remove, no watermark moved) writes no
    /// version: an empty commit is no Delta commit, and the replay would refuse it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_commit_with_nothing_to_say_writes_no_version() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("s", class)],
            serde_json::json!({}),
        )
        .await;
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let x = node.exporter.as_ref().unwrap();
        let mut st = x.root().await;
        let next = st.table.as_ref().unwrap().next;
        x.commit(&node, &mut st, vec![], crate::store::now_ms())
            .await
            .unwrap();
        assert_eq!(st.table.as_ref().unwrap().next, next);
        let commits = std::fs::read_dir(table.path().join("_delta_log"))
            .unwrap()
            .count() as u64;
        assert_eq!(commits, next);
        drop(st);
        // (a log waiting 5 s is 5 s of lag)
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        x.dirty.note_at(&log, crate::store::now_ms() - 5000);
        let mut m = String::new();
        x.metrics(&mut m);
        let lag: f64 = (m.lines())
            .find_map(|l| l.strip_prefix("icecore_export_lag_seconds "))
            .unwrap()
            .parse()
            .unwrap();
        assert!((5.0..60.0).contains(&lag), "{lag}");
    }

    /// Why: a row waits in its partition (its key's value, its event time's day, its accept
    /// time's where it has none) with its promoted columns, and past `max_open_partitions` a
    /// commit's new key partitions are `_other` (the model's `cap` and `overflow`); what waits
    /// is counted to `target_file_bytes`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_row_waits_in_its_partition_and_past_the_cap_in_other() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let more = serde_json::json!({
            "key": { "name": "sym", "from": { "json": "/s" } },
            "columns": [{ "name": "p", "from": { "json": "/p" }, "type": "double" }],
            "max_open_partitions": 1,
        });
        let node = open_with(data.path(), table.path(), None, &[], more).await;
        let x = node.exporter.as_ref().unwrap();
        let day = 86_400_000_000;
        let row = |s: &str, event_time_us: u64, accept_ms: u64| Row {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
            seq: 0,
            event_time_us,
            accept_ms,
            key: b"k".to_vec(),
            payload: format!(r#"{{"s":"{s}","p":1.5}}"#).into_bytes(),
            cols: vec![],
            messages: vec![],
        };
        let rows = vec![
            row("A", 2 * day, 9),
            row("A", 2 * day + 1, 9),
            row("B", 2 * day, 9),
            row("A", 0, 3 * day / 1000),
        ];
        let mut st = State::default();
        x.hold(rows, 7, &mut st);
        let got: Vec<(String, String, usize)> = (st.rows.iter())
            .map(|(p, r)| (p.key.clone().unwrap().1.unwrap(), p.dt.clone(), r.len()))
            .collect();
        let at = |k: &str, d: &str, n| (k.to_string(), d.to_string(), n);
        // (past the cap, the overflow's partition of the day it was accepted)
        let want = [
            at("A", "1970-01-03", 2),
            at(OTHER, "1970-01-01", 1),
            at(OTHER, "1970-01-04", 1),
        ];
        assert_eq!(got, want);
        assert!(
            st.rows
                .values()
                .flatten()
                .all(|r| r.cols == [Some(Val::Double(1.5))])
        );
        assert_eq!(
            (st.open, st.since, st.bytes),
            (1, Some(7), 4 * (17 + 1 + 64))
        );
    }

    /// Why (review of an earlier change): a day partition comes from a client's event time, so days count
    /// against `max_open_partitions` as key values do: events of 10,000 days are not 10,000
    /// PUTs a commit; past the cap they go to the day they were accepted.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn event_times_of_many_days_open_no_more_partitions_than_the_cap() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let more = serde_json::json!({ "max_open_partitions": 2 });
        let node = open_with(data.path(), table.path(), None, &[], more).await;
        let x = node.exporter.as_ref().unwrap();
        let day = 86_400_000_000;
        let rows = (1..=6).map(|d| Row {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
            seq: d,
            event_time_us: d * day,
            accept_ms: 9 * day / 1000,
            key: vec![],
            payload: vec![],
            cols: vec![],
            messages: vec![],
        });
        let mut st = State::default();
        x.hold(rows.collect(), 7, &mut st);
        let got: Vec<(&str, usize)> = (st.rows.iter())
            .map(|(p, r)| (&p.dt[..], r.len()))
            .collect();
        assert_eq!(
            got,
            [("1970-01-02", 1), ("1970-01-03", 1), ("1970-01-10", 4)]
        );
    }

    /// Why: what waits is committed once it reaches `target_file_bytes` or waited
    /// `max_delay_ms`, and not before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_commit_waits_for_its_size_or_its_delay() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let more = serde_json::json!({ "max_delay_ms": 60_000, "target_file_bytes": 200 });
        let node = open_with(data.path(), table.path(), None, &[("s", class)], more).await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let url = format!("file://{}", table.path().display());
        let now = crate::store::now_ms();
        let mut rows = vec![];
        for seq in 0..3u64 {
            let b = Batch::encode(&log, seq, &[(seq + 1, &[b'x'; 100][..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
            node.export_pass_at(now).await.unwrap();
            rows.push(scan(&url).await.unwrap().len());
        }
        node.export_pass_at(now + 60_000).await.unwrap();
        rows.push(scan(&url).await.unwrap().len());
        assert_eq!(
            rows,
            [0, 2, 2, 3],
            "164 bytes wait, 328 go, then the third by its delay"
        );
    }

    /// Why: a batch with no accept time on record (a `PCAP` chunk from before the node kept
    /// them) is taken as accepted at its newest event, not at the epoch: it is neither under
    /// `dt=1970-01-01` nor past remote retention for that alone, and it is counted.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_batch_with_no_accept_time_is_taken_at_its_newest_event_and_counted() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = open_with(data.path(), table.path(), None, &[], serde_json::json!({})).await;
        let x = node.exporter.as_ref().unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let day = 86_400_000_000;
        let b =
            Batch::parse(Batch::encode(&log, 0, &[(day, b"a"), (2 * day, b"b")]).unwrap()).unwrap();
        assert_eq!(b.accept_ms, None);
        assert_eq!(x.accept_of(&b, Some(5)), 5);
        assert_eq!(x.stats.untimed.load(Relaxed), 0);
        assert_eq!(x.accept_of(&b, None), 2 * day / 1000);
        assert_eq!(x.stats.untimed.load(Relaxed), 1);
        let mut m = String::new();
        x.metrics(&mut m);
        assert!(m.contains("icecore_export_untimed_total 1"), "{m}");
    }

    /// Why (review of an earlier change; the ExportWindow model's `at_end` and `all_times`): a pass reads a
    /// stream's writer logs one after another, so it reads an event of one log accepted after
    /// another log's it reads later. A copy in the later log, within the window of the first
    /// log's event, is skipped although the first log's newer events were read before it, and
    /// although that id was exported again a window later: the window lets go of nothing while
    /// it reads, and holds every accept time of an id.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_copy_in_a_log_read_later_is_skipped_whatever_an_earlier_log_read() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let more = serde_json::json!({ "dedup_window_ms": 200 });
        let classes = [("s", class.clone()), ("t", class)];
        let node = open_with(data.path(), table.path(), None, &classes, more).await;
        let mut seqs = std::collections::HashMap::new();
        let mut append = async |stream: &str, writer: &str, key: &[u8]| {
            let log = LogId {
                stream: stream.into(),
                writer: writer.into(),
                epoch: 1,
            };
            let seq = seqs.entry(log.clone()).or_insert(0u64);
            let b = Batch::encode_keyed(&log, *seq, &[(1, key, b"{}")]).unwrap();
            assert!(node.append(1, b).await.is_success());
            *seq += 1;
        };
        // (s: writer a's x, b's copy of it, a's y a window on; t: a's z, b's copy, a's z a
        // window on: z twice, b's copy within the first's window)
        append("s", "a", b"x").await;
        append("s", "b", b"x").await;
        append("t", "a", b"z").await;
        append("t", "b", b"z").await;
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        append("s", "a", b"y").await;
        append("t", "a", b"z").await;
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let rows = scan(&format!("file://{}", table.path().display()))
            .await
            .unwrap();
        let mut got: Vec<(String, String, Vec<u8>)> = (rows.into_iter())
            .map(|(_, r)| (r.stream, r.writer, r.key))
            .collect();
        got.sort();
        let row = |s: &str, w: &str, k: &[u8]| (s.to_string(), w.to_string(), k.to_vec());
        let want = [
            row("s", "a", b"x"),
            row("s", "a", b"y"),
            row("t", "a", b"z"),
            row("t", "a", b"z"),
        ];
        assert_eq!(got, want);
    }

    /// Why (review of an earlier change): a backlog (`export: true` turned on over old data, a history read
    /// back from `PCAP`) is never in memory whole: a pass that has read `target_file_bytes`
    /// commits it and reads on from there, so no file, and nothing waiting, holds more than
    /// that and one batch.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_backlog_is_committed_as_it_is_read_never_held_whole() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let more = serde_json::json!({ "target_file_bytes": 1000, "max_delay_ms": 60_000 });
        let node = open_with(data.path(), table.path(), None, &[("s", class)], more).await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        for seq in 0..50u64 {
            let b = Batch::encode(&log, seq, &[(seq + 1, &[b'x'; 100][..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        let now = crate::store::now_ms();
        node.export_pass_at(now).await.unwrap();
        let url = format!("file://{}", table.path().display());
        // (164 bytes a row as counted: the seventh reaches 1000, and its file is put; the
        // fiftieth, alone, waits for its delay)
        assert_eq!(
            scan(&url).await.unwrap().len(),
            49,
            "seven files in one pass"
        );
        node.export_pass_at(now + 60_000).await.unwrap();
        assert_eq!(scan(&url).await.unwrap().len(), 50);
        let files: Vec<usize> = (walk(table.path()).into_iter())
            .filter(|f| f.ends_with(".parquet"))
            .map(|f| rows_of(std::fs::read(f).unwrap().into()).unwrap().len())
            .collect();
        assert!(
            files.len() == 8 && files.iter().all(|&n| n <= 7),
            "{files:?}"
        );
        let st = node.exporter.as_ref().unwrap().root().await;
        assert!(st.rows.is_empty() && st.bytes == 0);
    }

    /// Why (E3): an `otel_traces` table is what an engine asks of spans: partitioned by the
    /// span's `service_name` (its resource's) and the hour, a span's fields as typed columns,
    /// each file sorted by start and holding a Bloom filter on `trace_id`, so a query by trace
    /// id or service reads little. A span stored before resources were kept (version 1) is
    /// there too, of no service (Hive's null).
    #[cfg(feature = "agents")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn spans_export_as_an_otel_traces_table() {
        use crate::extents::{Encoder, Extents};
        use parquet::file::reader::{FileReader, SerializedFileReader};
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let more = serde_json::json!({ "kind": "otel_traces" });
        // (the gateway stores spans encoded, as every event it writes: a class of none would
        // export their bytes, every column null; review of an earlier change's CI)
        let mut c = NodeConfig::single(0, "a", data.path().into(), "tok".into());
        let x = serde_json::json!({ "url": format!("file://{}", table.path().display()), "kind": "otel_traces" });
        c.export = Some(serde_json::from_value(x).unwrap());
        c.streams.insert("acme/*".into(), class.clone());
        let refused = LocalNode::open(c).await.err().map(|e| format!("{e:#}"));
        assert!(
            refused.as_deref().is_some_and(|e| e.contains("extents")),
            "{refused:?}"
        );
        (class.extents, class.retention_ms) = (true, Some(AGE));
        let node = open_with(data.path(), table.path(), None, &[("acme/*", class)], more).await;
        let log = LogId {
            stream: "acme/traces/t".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let span = |id: u8, start: u64, service: Option<&str>| {
            let mut s = serde_json::json!({
                "traceId": format!("{id:032x}"), "spanId": format!("{id:016x}"),
                "parentSpanId": "", "name": format!("op{id}"), "kind": 2,
                "startTimeUnixNano": start.to_string(), "endTimeUnixNano": (start + 5).to_string(),
                "status": { "code": 1, "message": "" }, "attributes": { "gen_ai.system": "x" },
            });
            if let Some(service) = service {
                s["version"] = 2.into();
                s["resource"] = serde_json::json!({ "service.name": service, "host": "h" });
            }
            s.to_string().into_bytes()
        };
        // (E4: a span stored as version 3, all it was sent, and a log record beside it)
        let v3 = serde_json::json!({
            "version": 3, "traceId": format!("{:032x}", 4), "spanId": format!("{:016x}", 4),
            "parentSpanId": "", "name": "chat", "kind": 3,
            "startTimeUnixNano": "400", "endTimeUnixNano": "405", "status": { "code": 0, "message": "" },
            "conversationId": "c-1", "requestModel": "gpt-5", "inputTokens": 12,
            "attributes": { "server.address": "api.example.com", "retries": 2 },
            "droppedAttributesCount": 1, "droppedEventsCount": 2, "droppedLinksCount": 3,
            "events": [{ "timeUnixNano": "401", "name": "exception", "attributes": {} }],
            "links": [{ "traceId": format!("{:032x}", 1), "spanId": format!("{:016x}", 1), "attributes": {} }],
            "inputMessages": [{ "role": "user", "parts": [{ "type": "text", "content": "hi" }] }],
            "outputMessages": [],
            "resource": { "service.name": "api" },
        });
        let record = serde_json::json!({
            "version": 3, "signal": "log", "traceId": format!("{:032x}", 4), "spanId": format!("{:016x}", 4),
            "timeUnixNano": "402", "observedTimeUnixNano": "403", "severityNumber": 9, "severityText": "INFO",
            "eventName": "", "body": "slow", "attributes": {}, "droppedAttributesCount": 0,
            "inputMessages": [], "outputMessages": [], "resource": { "service.name": "api" },
        });
        let events = [
            span(1, 300, Some("api")),
            span(2, 100, Some("api")),
            span(3, 200, None),
            v3.to_string().into_bytes(),
            record.to_string().into_bytes(),
        ];
        let mut enc = Encoder::new(Extents::default());
        let stored: Vec<Vec<u8>> = (events.iter().enumerate())
            .map(|(seq, e)| {
                let stored = enc.encode(seq as u64, e).unwrap();
                let mut chunks = crate::chunks::chunks(&stored, crate::chunks::CHUNK_BYTES);
                chunks.next().unwrap().to_vec()
            })
            .collect();
        let refs: Vec<(u64, &[u8])> = stored.iter().map(|e| (5, &e[..])).collect();
        assert!(
            node.append(1, Batch::encode(&log, 0, &refs).unwrap())
                .await
                .is_success()
        );
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        // (E5: the spans at `<url>/spans`, their messages at `<url>/messages`)
        let rows = scan(&format!("file://{}/spans", table.path().display()))
            .await
            .unwrap();
        let x = node.exporter.as_ref().unwrap();
        let layout = x.cfg.layout();
        assert_eq!(layout.columns(), ["topic", "service_name", "dt", "hr"]);
        let col = |name: &str| x.cfg.columns.iter().position(|c| c.name == name).unwrap();
        let (trace, start) = (col("trace_id"), col("start_time_unix_nano"));
        let mut got: Vec<(Option<String>, Option<Val>, Option<Val>)> = (rows.iter())
            .map(|(p, r)| {
                (
                    p.key.clone().unwrap().1,
                    r.cols[trace].clone(),
                    r.cols[start].clone(),
                )
            })
            .collect();
        got.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        let id = |i: u8| Some(Val::Str(format!("{i:032x}")));
        let want = vec![
            (None, id(3), Some(Val::Long(200))),
            (Some("api".into()), id(1), Some(Val::Long(300))),
            (Some("api".into()), id(2), Some(Val::Long(100))),
            (Some("api".into()), id(4), None),
            (Some("api".into()), id(4), Some(Val::Long(400))),
        ];
        assert_eq!(got, want);
        // (E4: every attribute a map, the GenAI ones typed, events, links and messages; a span
        // of version 2 has its GenAI attributes typed too, from its attributes)
        let of = |i: u8, at: Option<i64>, name: &str| {
            let (_, r) = (rows.iter())
                .find(|(_, r)| {
                    r.cols[trace] == id(i) && r.cols[start].clone().and_then(Val::long) == at
                })
                .unwrap();
            r.cols[col(name)].clone()
        };
        let s = |v: &str| Some(Val::Str(v.into()));
        let map = |kv: &[(&str, &str)]| {
            Some(Val::Map(
                kv.iter()
                    .map(|(k, v)| (k.to_string(), Some(v.to_string())))
                    .collect(),
            ))
        };
        assert_eq!(
            of(4, Some(400), "span_attributes"),
            map(&[("retries", "2"), ("server.address", "api.example.com")])
        );
        assert_eq!(
            of(4, Some(400), "resource_attributes"),
            map(&[("service.name", "api")])
        );
        assert_eq!(of(4, Some(400), "conversation_id"), s("c-1"));
        assert_eq!(of(4, Some(400), "request_model"), s("gpt-5"));
        assert_eq!(of(4, Some(400), "input_tokens"), Some(Val::Long(12)));
        assert_eq!(of(4, Some(400), "output_tokens"), None);
        assert_eq!(
            of(4, Some(400), "dropped_attributes_count"),
            Some(Val::Long(1))
        );
        assert_eq!(
            (
                of(4, Some(400), "dropped_events_count"),
                of(4, Some(400), "dropped_links_count")
            ),
            (Some(Val::Long(2)), Some(Val::Long(3)))
        );
        let hashes = |v: &serde_json::Value| messages(v).iter().map(|m| hex(m.hash)).collect();
        assert_eq!(
            of(4, Some(400), "input_messages"),
            Some(Val::List(hashes(&v3["inputMessages"])))
        );
        assert_eq!(of(4, Some(400), "output_messages"), Some(Val::List(vec![])));
        assert_eq!(of(4, Some(400), "events"), s(&v3["events"].to_string()));
        assert_eq!(of(4, Some(400), "links"), s(&v3["links"].to_string()));
        assert_eq!(of(4, Some(400), "signal"), None);
        assert_eq!(of(4, None, "signal"), s("log"));
        assert_eq!(of(4, None, "body"), s("slow"));
        assert_eq!(of(4, None, "time_unix_nano"), Some(Val::Long(402)));
        assert_eq!(of(4, None, "severity_text"), s("INFO"));
        assert_eq!(of(1, Some(300), "gen_ai_system"), s("x"));
        assert_eq!(
            of(1, Some(300), "span_attributes"),
            map(&[("gen_ai.system", "x")])
        );
        assert_eq!(of(3, Some(200), "resource_attributes"), None);
        // (each file: sorted by start, a Bloom filter on trace_id)
        for f in walk(table.path())
            .into_iter()
            .filter(|f| f.ends_with(".parquet") && f.contains("/spans/topic="))
        {
            let bytes = Bytes::from(std::fs::read(&f).unwrap());
            let starts: Vec<Option<Val>> = rows_of(bytes.clone())
                .unwrap()
                .into_iter()
                .map(|r| r.cols[start].clone())
                .collect();
            let mut sorted = starts.clone();
            sorted.sort_by_key(|v| v.clone().and_then(Val::long));
            assert_eq!(starts, sorted, "{f}");
            let r = SerializedFileReader::new(bytes).unwrap();
            let schema = r.metadata().file_metadata().schema_descr();
            let i = (0..schema.num_columns()).find(|&i| schema.column(i).name() == "trace_id");
            let chunk = r.metadata().row_group(0).column(i.unwrap());
            assert!(
                chunk.bloom_filter_offset().is_some(),
                "{f}: no Bloom filter on trace_id"
            );
        }
    }

    /// Why (E3, the ExportTakeover model's `lease` off): two nodes hold one log, as a stream's
    /// replicas do, and both export it to one table whoever owns it, an old owner still in
    /// its pass after the lease moved: PutMode::Create of the version after the one read,
    /// and a pass that is refused reads the table again, keep each event in the table once.
    #[test]
    fn two_nodes_exporting_one_log_keep_each_event_once() {
        let steps = prop::collection::vec((0u8..3, 1u32..3), 1..16);
        proptest!(ProptestConfig { cases: 12, ..ProptestConfig::default() }, |(steps in steps)| {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
            rt.block_on(async {
                let (a, b, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
                let classes = [("s", StreamConfig { export: true, ..Default::default() })];
                let more = || serde_json::json!({});
                let nodes = [
                    open_with(a.path(), table.path(), None, &classes, more()).await,
                    open_with(b.path(), table.path(), None, &classes, more()).await,
                ];
                let log = LogId { stream: "s".into(), writer: "w".into(), epoch: 1 };
                let url = format!("file://{}", table.path().display());
                let mut seq = 0u64;
                for (what, n) in steps {
                    match what {
                        // (the same batch on both, as replicas hold it)
                        0 => {
                            for _ in 0..n {
                                let b = Batch::encode(&log, seq, &[(seq + 1, b"e")]).unwrap();
                                for node in &nodes {
                                    assert!(node.append(1, b.clone()).await.is_success());
                                }
                                seq += 1;
                            }
                        }
                        i => _ = nodes[i as usize - 1].export_pass_at(crate::store::now_ms()).await,
                    }
                    let mut got: Vec<u64> = scan(&url).await.unwrap().iter().map(|r| r.1.seq).collect();
                    got.sort();
                    assert!(got.windows(2).all(|w| w[0] != w[1]), "an event twice: {got:?}");
                    assert!(got.iter().all(|&s| s < seq));
                }
                // (each passes until the table holds what it read, a refused pass again)
                for _ in 0..4 {
                    for node in &nodes {
                        let _ = node.export_pass_at(crate::store::now_ms()).await;
                    }
                }
                let mut got: Vec<u64> = scan(&url).await.unwrap().iter().map(|r| r.1.seq).collect();
                got.sort();
                assert_eq!(got, (0..seq).collect::<Vec<_>>());
            });
        });
    }

    /// Why (E3): a node exports a stream only while its cluster says it does (`route`: the
    /// archive's first fresh node), to its tenant's table; until then the stream's logs wait
    /// noted, its lag not this node's, and once it does (a takeover) they are read from the
    /// table's watermark.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stream_another_node_exports_waits_and_is_read_once_this_node_does() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("t1/*", class)],
            serde_json::json!({}),
        )
        .await;
        let x = node.exporter.as_ref().unwrap();
        let mine = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let m = mine.clone();
        let route = move |s: &str| {
            m.load(Relaxed)
                .then(|| (s.split('/').next().unwrap().to_string(), false))
        };
        assert!(x.route.set(Box::new(route)).is_ok());
        let log = LogId {
            stream: "t1/s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        for seq in 0..3u64 {
            let b = Batch::encode(&log, seq, &[(seq + 1, b"x")]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        let tenant = format!("file://{}/t1", table.path().display());
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        assert!(!table.path().join("t1").exists(), "another node's");
        let lag = |x: &Exporter| {
            let mut m = String::new();
            x.metrics(&mut m);
            m.contains("icecore_export_lag_seconds 0\n")
        };
        assert!(lag(x), "no lag of a stream another node exports");
        mine.store(true, Relaxed);
        assert!(!lag(x), "this node's now, waiting");
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let rows = scan(&tenant).await.unwrap();
        assert_eq!(
            rows.len(),
            3,
            "read once this node exports it, to its tenant's table"
        );
    }

    /// A route of a test: stream `mine` to its tenant's table (the part before its `/`), the
    /// others to none, as a cluster says where this node is the archiver of `mine` alone.
    fn route_of(mine: &'static str) -> Route {
        Box::new(move |s: &str| {
            (s == mine).then(|| (s.split('/').next().unwrap().to_string(), false))
        })
    }

    /// Why (E3, review of an earlier change; the ExportShared model's `rebase`): a tenant's table has a
    /// writer a stream, its archiver, so two nodes commit to it by design. A commit whose version
    /// the other writer took reads what it missed and commits at the next: no pass fails, and
    /// each event is in the table once (the reference), however the passes interleave.
    #[test]
    fn two_writers_of_one_table_commit_their_own_logs_and_no_pass_fails() {
        let steps = prop::collection::vec(0u8..4, 1..16);
        proptest!(ProptestConfig { cases: 12, ..ProptestConfig::default() }, |(steps in steps)| {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
            rt.block_on(async {
                let (a, b, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
                let classes = [("t1/*", StreamConfig { export: true, ..Default::default() })];
                let more = || serde_json::json!({});
                let nodes = [
                    open_with(a.path(), table.path(), None, &classes, more()).await,
                    open_with(b.path(), table.path(), None, &classes, more()).await,
                ];
                let names = ["t1/a", "t1/b"];
                for (node, name) in nodes.iter().zip(names) {
                    assert!(node.exporter.as_ref().unwrap().route.set(route_of(name)).is_ok());
                }
                let url = format!("file://{}/t1", table.path().display());
                let mut seqs = [0u64; 2];
                let mut steps = steps;
                // (each passes at the end, twice: the table holds every event)
                steps.extend([2, 3, 2, 3]);
                for what in steps {
                    match what {
                        // (the same batch on both, as replicas hold it)
                        0 | 1 => {
                            let l = what as usize;
                            let log = LogId { stream: names[l].into(), writer: "w".into(), epoch: 1 };
                            let b = Batch::encode(&log, seqs[l], &[(seqs[l] + 1, b"e")]).unwrap();
                            for node in &nodes {
                                assert!(node.append(1, b.clone()).await.is_success());
                            }
                            seqs[l] += 1;
                        }
                        i => nodes[i as usize - 2].export_pass_at(crate::store::now_ms()).await.unwrap(),
                    }
                    let rows = if table.path().join("t1").exists() { scan(&url).await.unwrap() } else { vec![] };
                    let mut got: Vec<(String, u64)> = rows.iter().map(|r| (r.1.stream.clone(), r.1.seq)).collect();
                    got.sort();
                    assert!(got.windows(2).all(|w| w[0] != w[1]), "an event twice: {got:?}");
                }
                let mut got: Vec<(String, u64)> = scan(&url).await.unwrap().iter().map(|r| (r.1.stream.clone(), r.1.seq)).collect();
                got.sort();
                let want: Vec<(String, u64)> = (0..2).flat_map(|l| (0..seqs[l]).map(move |s| (names[l].to_string(), s))).collect();
                assert_eq!(got, want);
            });
        });
    }

    /// Why (E3, review of an earlier change; the ExportShared model's `note_held`): a node restarted while
    /// another node exports a stream it holds knows nothing noted; once it takes the stream
    /// over, the stream's tail is read from the table's watermark, though nothing is appended
    /// to it again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_restarted_takes_over_a_stream_s_tail_with_no_append_after() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let classes = [(
            "t1/*",
            StreamConfig {
                export: true,
                ..Default::default()
            },
        )];
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &classes,
            serde_json::json!({}),
        )
        .await;
        let log = LogId {
            stream: "t1/s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        for seq in 0..3u64 {
            let b = Batch::encode(&log, seq, &[(seq + 1, b"x")]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        drop(node);
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &classes,
            serde_json::json!({}),
        )
        .await;
        let x = node.exporter.as_ref().unwrap();
        let mine = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let m = mine.clone();
        let route = move |s: &str| m.load(Relaxed).then(|| (s[..2].to_string(), false));
        assert!(x.route.set(Box::new(route)).is_ok());
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        mine.store(true, Relaxed);
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let tenant = format!("file://{}/t1", table.path().display());
        assert_eq!(scan(&tenant).await.unwrap().len(), 3, "the tail taken over");
    }

    /// Why: every append is noted for the export (`LocalNode::durable`), the logs of streams no
    /// export class names among them; a pass settles those at once, so none waits for ever.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_log_of_no_export_class_waits_no_pass() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("s", class)],
            serde_json::json!({}),
        )
        .await;
        let log = LogId {
            stream: "other".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(1, b"x")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        let x = node.exporter.as_ref().unwrap();
        assert!(!x.dirty.all().is_empty(), "noted");
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        assert!(x.dirty.all().is_empty(), "settled");
    }

    /// Why (E3, review of an earlier change): a pass that fails settles none of the logs of its table, so
    /// the export's lag goes on growing while the store is down; and it is counted.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_pass_leaves_its_logs_waiting_and_its_lag_growing() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("s", class)],
            serde_json::json!({}),
        )
        .await;
        let x = node.exporter.as_ref().unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(1, b"x")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        x.dirty.note_at(&log, crate::store::now_ms() - 5000);
        x.faults.lock().fail_commit = true;
        assert!(node.export_pass_at(crate::store::now_ms()).await.is_err());
        assert_eq!(x.stats.failures.load(Relaxed), 1);
        let mut m = String::new();
        x.metrics(&mut m);
        let lag = m
            .lines()
            .find_map(|l| l.strip_prefix("icecore_export_lag_seconds "));
        let lag: f64 = lag.unwrap().parse().unwrap();
        assert!(lag >= 5.0, "the log still waits: {m}");
    }

    /// Why (E3, review of an earlier change): on a cluster every table is under the export's url, each in
    /// a directory of its own (`_`: the streams of no tenant), so none nests inside another (a
    /// VACUUM of one would take the others' files), and a table no stream goes to is not made.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cluster_s_tables_sit_side_by_side_and_one_no_stream_goes_to_is_not_made() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("*", class)],
            serde_json::json!({}),
        )
        .await;
        let x = node.exporter.as_ref().unwrap();
        let mine = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let m = mine.clone();
        let route = move |s: &str| {
            m.load(Relaxed)
                .then(|| (s.split_once('/').map_or("_", |t| t.0).to_string(), false))
        };
        assert!(x.route.set(Box::new(route)).is_ok());
        for stream in ["s", "t1/s"] {
            let log = LogId {
                stream: stream.into(),
                writer: "w".into(),
                epoch: 1,
            };
            let b = Batch::encode(&log, 0, &[(1, b"x")]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        assert_eq!(walk(table.path()), Vec::<String>::new(), "no table");
        mine.store(true, Relaxed);
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        assert!(
            !table.path().join("_delta_log").exists(),
            "no table at the url"
        );
        for t in ["_", "t1"] {
            let url = format!("file://{}/{t}", table.path().display());
            assert_eq!(scan(&url).await.unwrap().len(), 1, "{t}");
        }
    }

    /// Why (E3, review of an earlier change): a deleted tenant's table is emptied by its streams' exporter
    /// (each file removed, then deleted from the store), what its streams held since is not
    /// written, and their logs wait no more.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_deleted_tenant_s_table_is_emptied_and_its_logs_settled() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let more = serde_json::json!({ "compact_grace_ms": 0 });
        let node = open_with(data.path(), table.path(), None, &[("t1/*", class)], more).await;
        let x = node.exporter.as_ref().unwrap();
        let gone = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let g = gone.clone();
        let route = move |_: &str| Some(("t1".to_string(), g.load(Relaxed)));
        assert!(x.route.set(Box::new(route)).is_ok());
        let log = LogId {
            stream: "t1/s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let append = |seq: u64| {
            let node = node.clone();
            let log = log.clone();
            async move {
                let b = Batch::encode(&log, seq, &[(seq + 1, b"x")]).unwrap();
                assert!(node.append(1, b).await.is_success());
            }
        };
        append(0).await;
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let tenant = format!("file://{}/t1", table.path().display());
        assert_eq!(scan(&tenant).await.unwrap().len(), 1);
        gone.store(true, Relaxed);
        append(1).await;
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        assert_eq!(scan(&tenant).await.unwrap().len(), 0, "emptied");
        let parquet = walk(table.path())
            .into_iter()
            .filter(|f| f.ends_with(".parquet"));
        assert_eq!(parquet.count(), 0, "its files deleted from the store");
        assert!(x.dirty.all().is_empty(), "its logs wait no more");
    }

    fn walk(d: &std::path::Path) -> Vec<String> {
        let mut out = vec![];
        for e in std::fs::read_dir(d).unwrap().flatten() {
            let p = e.path();
            if p.is_dir() {
                out.extend(walk(&p));
            } else {
                out.push(p.display().to_string());
            }
        }
        out
    }

    /// E5's steps (the ExportCompact model's, at one node): a call of the conversation (its
    /// history so far as its input, `n` new messages and a reply), a pass, a restart, a pass
    /// that fails between the messages' commit and the spans' (`fail_commit`), one that fails
    /// mid-compaction, a delete of the conversation's stream.
    #[cfg(feature = "agents")]
    #[derive(Clone, Debug)]
    enum Call {
        Span(u8),
        /// a call sent again: the conversation so far as its input, no reply (every message
        /// known)
        Retry,
        Pass,
        Restart,
        FailCommit,
        FailCompact,
        Delete,
    }

    #[cfg(feature = "agents")]
    fn call() -> impl Strategy<Value = Call> {
        prop_oneof![
            4 => (1u8..3).prop_map(Call::Span),
            1 => Just(Call::Retry),
            3 => Just(Call::Pass),
            1 => Just(Call::Restart),
            1 => Just(Call::FailCommit),
            1 => Just(Call::FailCompact),
            1 => Just(Call::Delete),
        ]
    }

    /// A span the gateway stored (version 3) of conversation `c-1`, call `n`, its messages.
    #[cfg(feature = "agents")]
    fn call_span(
        n: u64,
        input: &[serde_json::Value],
        output: &[serde_json::Value],
    ) -> serde_json::Value {
        call_span_of("c-1", n, input, output)
    }

    #[cfg(feature = "agents")]
    fn call_span_of(
        conv: &str,
        n: u64,
        input: &[serde_json::Value],
        output: &[serde_json::Value],
    ) -> serde_json::Value {
        let start = 1_796_428_800_000_000_000u64 + n * 1000;
        serde_json::json!({
            "version": 3, "traceId": format!("{n:032x}"), "spanId": format!("{n:016x}"),
            "parentSpanId": "", "name": "chat", "kind": 3,
            "startTimeUnixNano": start.to_string(), "endTimeUnixNano": (start + 1).to_string(),
            "status": { "code": 0, "message": "" }, "conversationId": conv,
            "attributes": {}, "droppedAttributesCount": 0, "events": [], "droppedEventsCount": 0,
            "links": [], "droppedLinksCount": 0, "inputMessages": input, "outputMessages": output,
            "resource": { "service.name": "api" }, "future": "kept",
        })
    }

    /// `spans` appended to `log` as the gateway stores them (trace-codec encoded, a chain of
    /// their own), their event times their starts'.
    #[cfg(feature = "agents")]
    async fn append_spans(
        node: &Arc<LocalNode>,
        log: &LogId,
        seq: u64,
        spans: &[serde_json::Value],
    ) {
        use crate::extents::{Encoder, Extents};
        let mut enc = Encoder::new(Extents::default());
        let stored: Vec<(u64, Vec<u8>)> = (spans.iter().enumerate())
            .map(|(i, s)| {
                let start: u64 = s["startTimeUnixNano"].as_str().unwrap().parse().unwrap();
                let e = enc
                    .encode(seq + i as u64, s.to_string().as_bytes())
                    .unwrap();
                let first = crate::chunks::chunks(&e, crate::chunks::CHUNK_BYTES)
                    .next()
                    .unwrap();
                (start / 1000, first.to_vec())
            })
            .collect();
        let refs: Vec<(u64, &[u8])> = stored.iter().map(|e| (e.0, &e.1[..])).collect();
        assert!(
            node.append(1, Batch::encode(log, seq, &refs).unwrap())
                .await
                .is_success()
        );
    }

    #[cfg(feature = "agents")]
    async fn open_traces(data: &std::path::Path, table: &std::path::Path) -> Arc<LocalNode> {
        let class = StreamConfig {
            export: true,
            extents: true,
            ..Default::default()
        };
        // (`timeout_ms`: as the export model's `config`)
        let more = serde_json::json!({ "kind": "otel_traces", "compact_files": 2, "checkpoint_interval": 2, "compact_grace_ms": 0, "timeout_ms": 120_000 });
        open_with(data, table, None, &[("acme/*", class)], more).await
    }

    /// The trace tables as a reader finds them: each live span's id and the hashes its input
    /// names, and each message by its partition; each message once a partition, and every hash
    /// a span names in its partition (the model's `MsgOnce` and `NoDangling`).
    #[cfg(feature = "agents")]
    async fn trace_tables(
        table: &std::path::Path,
    ) -> (Vec<(String, Vec<String>)>, HashMap<String, Message>) {
        let url = format!("file://{}", table.display());
        let spans = scan(&format!("{url}/spans")).await.unwrap();
        let msgs = scan_messages(&format!("{url}/messages")).await.unwrap();
        let x = Exporter::open(
            &serde_json::from_value(serde_json::json!({ "url": url, "kind": "otel_traces" }))
                .unwrap(),
        )
        .unwrap();
        let col = |name: &str| x.cfg.columns.iter().position(|c| c.name == name).unwrap();
        let mut by: HashMap<(String, String), HashMap<String, Message>> = HashMap::new();
        for (p, m) in msgs {
            assert_eq!(m.conversation_id.as_deref(), p.topic.strip_prefix("acme/"));
            let again = by
                .entry((p.topic.clone(), p.dt.clone()))
                .or_default()
                .insert(hex(m.hash), m);
            assert!(again.is_none(), "a message twice in {p:?}");
        }
        let mut out = vec![];
        let mut all = HashMap::new();
        for (p, r) in spans {
            let Some(Val::Str(id)) = r.cols[col("span_id")].clone() else {
                panic!("{r:?}")
            };
            let Some(Val::List(input)) = r.cols[col("input_messages")].clone() else {
                panic!("{r:?}")
            };
            let Some(Val::List(output)) = r.cols[col("output_messages")].clone() else {
                panic!("{r:?}")
            };
            let part = by.get(&(p.topic.clone(), p.dt.clone()));
            for h in input.iter().chain(&output) {
                let m = part.and_then(|m| m.get(h));
                assert!(
                    m.is_some(),
                    "span {id} names {h}, no message of its partition"
                );
                all.insert(h.clone(), m.unwrap().clone());
            }
            // (its payload: what no column holds, the messages not among it)
            let rest: serde_json::Value = serde_json::from_slice(&r.payload).unwrap();
            assert_eq!(rest, serde_json::json!({ "version": 3, "future": "kept" }));
            out.push((id, input));
        }
        out.sort();
        (out, all)
    }

    #[cfg(feature = "agents")]
    async fn run_traces(steps: Vec<Call>) {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut node = open_traces(data.path(), table.path()).await;
        let (mut history, mut sent, mut n, mut epoch, mut floor) =
            (vec![], vec![], 0u64, 1u64, 0u64);
        let now = || crate::store::now_ms();
        let stream = "acme/c-1";
        for s in steps {
            match s {
                Call::Span(k) => {
                    n += 1;
                    for i in 0..k {
                        history.push(serde_json::json!({ "role": "user", "parts": [{ "type": "text", "content": format!("ask {n}.{i}") }] }));
                    }
                    let reply = serde_json::json!({ "role": "assistant", "parts": [{ "type": "text", "content": format!("reply {n}") }] });
                    let span = call_span(n, &history, std::slice::from_ref(&reply));
                    let log = LogId {
                        stream: stream.into(),
                        writer: format!("w{n}"),
                        epoch,
                    };
                    append_spans(&node, &log, 0, std::slice::from_ref(&span)).await;
                    sent.push((epoch, format!("{n:016x}"), history.clone()));
                    history.push(reply);
                }
                Call::Retry => {
                    n += 1;
                    let span = call_span(n, &history, &[]);
                    let log = LogId {
                        stream: stream.into(),
                        writer: format!("w{n}"),
                        epoch,
                    };
                    append_spans(&node, &log, 0, std::slice::from_ref(&span)).await;
                    sent.push((epoch, format!("{n:016x}"), history.clone()));
                }
                Call::Pass => {
                    node.export_pass_at(now()).await.unwrap();
                    let (got, _) = trace_tables(table.path()).await;
                    for (id, _) in &got {
                        assert!(sent.iter().any(|s| s.0 >= floor && &s.1 == id), "{id}");
                    }
                    assert!(got.windows(2).all(|w| w[0].0 != w[1].0), "a span twice");
                }
                Call::Restart => {
                    drop(node);
                    node = open_traces(data.path(), table.path()).await;
                }
                Call::FailCommit | Call::FailCompact => {
                    let x = node.exporter.as_ref().unwrap();
                    let fail = matches!(s, Call::FailCommit);
                    (x.faults.lock().fail_commit, x.faults.lock().fail_compact) = (fail, !fail);
                    let _ = node.export_pass_at(now()).await;
                    *x.faults.lock() = Faults::default();
                }
                Call::Delete => {
                    let f = node.delete_stream(stream).await.unwrap();
                    if f > 0 {
                        (floor, epoch) = (f, f);
                    }
                }
            }
        }
        node.export_pass_at(now()).await.unwrap();
        let (got, all) = trace_tables(table.path()).await;
        let mut want: Vec<(String, Vec<serde_json::Value>)> = sent
            .into_iter()
            .filter(|s| s.0 >= floor)
            .map(|s| (s.1, s.2))
            .collect();
        want.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            got.iter().map(|g| &g.0).collect::<Vec<_>>(),
            want.iter().map(|w| &w.0).collect::<Vec<_>>()
        );
        // (each call's conversation rebuilt by its hashes, in order)
        for ((_, hashes), (_, input)) in got.iter().zip(&want) {
            let rebuilt: Vec<serde_json::Value> = hashes
                .iter()
                .map(|h| {
                    let m = &all[h];
                    let mut v: serde_json::Value = serde_json::from_str(&m.content).unwrap();
                    v["role"] = m.role.clone().into();
                    v
                })
                .collect();
            assert_eq!(&rebuilt, input);
        }
    }

    /// Why (E5, the ExportCompact model's `topic_check` and `live_check`): two nodes holding
    /// two conversations export them to one scope's tables, compacting as they go: both nodes
    /// both conversations (a takeover's overlap: a refused messages commit finds its topic
    /// touched and reads the tables again; two compactions of one partition, one lands), or
    /// each its own (a refused commit goes on at the next version). Each span stays once, each
    /// message once a partition, every hash a span names in its partition, and in the end every
    /// call is rebuilt.
    #[cfg(feature = "agents")]
    #[test]
    fn two_nodes_exporting_two_conversations_keep_each_span_and_message_once() {
        let steps = prop::collection::vec((0u8..4, 1u8..3), 1..14);
        proptest!(ProptestConfig { cases: 12, ..ProptestConfig::default() }, |(steps in steps, shared in any::<bool>())| {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
            rt.block_on(async {
                let (a, b, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
                let nodes = [open_traces(a.path(), table.path()).await, open_traces(b.path(), table.path()).await];
                for (i, node) in nodes.iter().enumerate() {
                    let mine = format!("c-{}", i + 1);
                    let route = move |s: &str| (shared || s.ends_with(&mine)).then(|| ("_".to_string(), false));
                    assert!(node.exporter.as_ref().unwrap().route.set(Box::new(route)).is_ok());
                }
                let at = table.path().join("_");
                let (mut history, mut sent, mut n) = ([vec![], vec![]], vec![], 0u64);
                for (what, k) in steps {
                    match what {
                        // (a call of conversation c-1 or c-2, the same batch on both, as replicas hold it)
                        0 | 1 => {
                            let (c, conv) = (what as usize, format!("c-{}", what + 1));
                            n += 1;
                            for i in 0..k {
                                history[c].push(serde_json::json!({ "role": "user", "content": format!("{conv} ask {n}.{i}") }));
                            }
                            let span = call_span_of(&conv, n, &history[c], &[]);
                            let log = LogId { stream: format!("acme/{conv}"), writer: format!("w{n}"), epoch: 1 };
                            for node in &nodes {
                                append_spans(node, &log, 0, std::slice::from_ref(&span)).await;
                            }
                            sent.push((format!("{n:016x}"), history[c].clone()));
                        }
                        i => _ = nodes[i as usize - 2].export_pass_at(crate::store::now_ms()).await,
                    }
                    if at.join("spans").exists() && at.join("messages").exists() {
                        trace_tables(&at).await;
                    }
                }
                for _ in 0..4 {
                    for node in &nodes {
                        let _ = node.export_pass_at(crate::store::now_ms()).await;
                    }
                }
                if sent.is_empty() {
                    return;
                }
                let (got, all) = trace_tables(&at).await;
                sent.sort_by(|x, y| x.0.cmp(&y.0));
                assert_eq!(got.iter().map(|g| &g.0).collect::<Vec<_>>(), sent.iter().map(|s| &s.0).collect::<Vec<_>>());
                for ((_, hashes), (_, input)) in got.iter().zip(&sent) {
                    let rebuilt: Vec<serde_json::Value> = hashes.iter().map(|h| {
                        let mut v: serde_json::Value = serde_json::from_str(&all[h].content).unwrap();
                        v["role"] = all[h].role.clone().into();
                        v
                    }).collect();
                    assert_eq!(&rebuilt, input);
                }
            });
        });
    }

    /// Why (E5): `compact_files: 0` never compacts, `checkpoint_interval: 0` never checkpoints,
    /// and a compaction a delete overtook (the
    /// stream deleted after its files were read: `overtaken`) is dropped, its files still
    /// live and its merged file an orphan; files of a deleted stream that no commit removed
    /// yet are not merged into a live one.
    #[cfg(feature = "agents")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn compaction_never_merges_what_a_delete_took() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            extents: true,
            ..Default::default()
        };
        let more = serde_json::json!({ "kind": "otel_traces", "compact_files": 0, "checkpoint_interval": 0, "compact_grace_ms": 0 });
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("acme/*", class.clone())],
            more,
        )
        .await;
        let m = |t: &str| serde_json::json!({ "role": "user", "content": t });
        let url = format!("file://{}", table.path().display());
        for n in 1..=3u64 {
            let log = LogId {
                stream: "acme/c-1".into(),
                writer: format!("w{n}"),
                epoch: 1,
            };
            append_spans(&node, &log, 0, &[call_span(n, &[m(&format!("q{n}"))], &[])]).await;
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
        }
        let count = |t: &'static str| {
            let url = format!("{url}/{t}");
            async move { live_files(&url).await.unwrap().len() }
        };
        assert_eq!(
            (count("spans").await, count("messages").await),
            (3, 3),
            "0: never"
        );
        let last = table.path().join("spans/_delta_log/_last_checkpoint");
        assert!(!last.exists(), "checkpoint_interval 0: no checkpoint");
        // (the same files, compacting: a delete overtakes the merge of each table)
        drop(node);
        let more =
            serde_json::json!({ "kind": "otel_traces", "compact_files": 2, "compact_grace_ms": 0 });
        let node = open_with(data.path(), table.path(), None, &[("acme/*", class)], more).await;
        let x = node.exporter.as_ref().unwrap();
        x.faults.lock().overtaken = 2;
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let got = (count("spans").await, count("messages").await);
        assert_eq!(got, (3, 3), "both merges dropped");
        assert_eq!(trace_tables(table.path()).await.0.len(), 3);
        // (deleted, then compacted before any commit removes its files: nothing merged)
        node.delete_stream("acme/c-1").await.unwrap();
        {
            let mut states = x.state.lock().await;
            let st = states.get_mut("_").unwrap();
            x.compact(&node, st, true, crate::store::now_ms())
                .await
                .unwrap();
            x.compact(&node, st, false, crate::store::now_ms())
                .await
                .unwrap();
        }
        assert!(scan(&format!("{url}/spans")).await.unwrap().is_empty());
        // (the spans' merge dropped every row: its removes alone, a change of the data; review
        // of an earlier change)
        let log = table.path().join("spans/_delta_log");
        let newest = (std::fs::read_dir(&log).unwrap())
            .filter_map(|e| version_of(&e.unwrap().file_name().into_string().unwrap()))
            .max()
            .unwrap();
        let last = std::fs::read_to_string(log.join(format!("{newest:020}.json"))).unwrap();
        for line in last.lines() {
            let a: Action = serde_json::from_str(line).unwrap();
            assert_eq!(a.remove.map(|r| r.data_change), Some(true), "{line}");
        }
        // (a messages file of deleted spans alone is left to the commit that removes it, and
        // a merge picked before the delete is dropped)
        assert_eq!(count("messages").await, 3, "not merged");
        {
            let mut states = x.state.lock().await;
            let st = states.get_mut("_").unwrap();
            let picked: Vec<(String, File)> = (st.mtable.as_ref().unwrap().files.iter())
                .map(|(p, f)| (p.clone(), f.clone()))
                .collect();
            let dir = picked[0].0.rsplit_once('/').unwrap().0.to_string();
            x.merge(&node, st, true, &dir, picked, crate::store::now_ms())
                .await
                .unwrap();
        }
        assert_eq!(count("messages").await, 3, "the merge dropped");
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        assert_eq!(
            (count("spans").await, count("messages").await),
            (0, 0),
            "removed, none added"
        );
    }

    /// Why (review of an earlier change, the ExportCompact model's `carry`): a delete below some spans of a
    /// stream only (a writer of a later epoch survives it) removes the messages file of the
    /// spans deleted; a message a surviving span named, deduplicated against that file, is
    /// written again by the commit that removes it, so no hash names nothing.
    #[cfg(feature = "agents")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_delete_below_some_spans_keeps_the_messages_the_others_name() {
        let (data, table, store) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        // (a class with remote retention, its spans within it: the carry takes them)
        let class = StreamConfig {
            export: true,
            extents: true,
            tier: true,
            retention_ms: Some(AGE),
            remote_retention_ms: Some(AGE),
            ..Default::default()
        };
        let more =
            serde_json::json!({ "kind": "otel_traces", "compact_files": 0, "compact_grace_ms": 0 });
        let node = open_with(
            data.path(),
            table.path(),
            Some(store.path()),
            &[("acme/*", class)],
            more,
        )
        .await;
        let m = |t: &str| serde_json::json!({ "role": "user", "content": t });
        let (m0, m1) = (m("first"), m("second"));
        let append =
            |conv: &str, writer: &str, epoch: u64, n: u64, input: Vec<serde_json::Value>| {
                let log = LogId {
                    stream: format!("acme/{conv}"),
                    writer: writer.into(),
                    epoch,
                };
                let (node, span) = (node.clone(), call_span_of(conv, n, &input, &[]));
                async move { append_spans(&node, &log, 0, &[span]).await }
            };
        // (epoch 1's span and another conversation's, which names one of its messages too;
        // then epoch 3's, which names epoch 1's other message, beside a later span of epoch 1
        // in one file)
        // (a span at the floor's epoch survives too, and names epoch 1's third message; the
        // other conversation's is of a later epoch)
        append(
            "c-1",
            "w1",
            1,
            1,
            vec![m0.clone(), m("at the floor"), m("shared")],
        )
        .await;
        append("c-2", "x", 5, 10, vec![m("shared")]).await;
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        append("c-1", "w2", 3, 2, vec![m0.clone(), m1.clone()]).await;
        append("c-1", "w2b", 2, 4, vec![m("at the floor")]).await;
        append("c-1", "w1b", 1, 3, vec![m("late")]).await;
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        // (the delete reaches the node below epoch 2: the first writer's log goes)
        node.deleted("acme/c-1", 2, crate::store::now_ms());
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let (got, all) = trace_tables(table.path()).await;
        let second = got
            .iter()
            .find(|g| g.0 == format!("{:016x}", 2))
            .expect("the second span");
        assert!(
            !got.iter().any(|g| g.0 == format!("{:016x}", 1)),
            "the first deleted"
        );
        let rebuilt: Vec<serde_json::Value> = (second.1.iter())
            .map(|h| {
                let mut v: serde_json::Value = serde_json::from_str(&all[h].content).unwrap();
                v["role"] = all[h].role.clone().into();
                v
            })
            .collect();
        assert_eq!(rebuilt, [m0.clone(), m1.clone()]);
        // (the conversation's messages are those its surviving spans name: none another
        // conversation's span names, none of the spans deleted)
        let url = format!("file://{}/messages", table.path().display());
        let mut held: Vec<String> = (scan_messages(&url).await.unwrap().into_iter())
            .filter(|(p, _)| p.topic == "acme/c-1")
            .map(|(_, m)| m.content)
            .collect();
        held.sort();
        let mut want: Vec<String> = [m0, m1, m("late"), m("at the floor")]
            .iter()
            .map(|v| messages(&serde_json::json!([v]))[0].content.clone())
            .collect();
        want.sort();
        assert_eq!(held, want);
    }

    /// Why (review of an earlier change): the messages of a scope no span comes to any more go once
    /// expired (a day past their newest span, plus remote retention), though nothing else
    /// commits: they hold prompt content.
    #[cfg(feature = "agents")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_idle_scope_s_messages_expire() {
        let (data, table, store) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let class = StreamConfig {
            export: true,
            extents: true,
            tier: true,
            retention_ms: Some(AGE),
            remote_retention_ms: Some(AGE),
            ..Default::default()
        };
        let more = serde_json::json!({ "kind": "otel_traces", "compact_grace_ms": 0 });
        let node = open_with(
            data.path(),
            table.path(),
            Some(store.path()),
            &[("acme/*", class)],
            more,
        )
        .await;
        let log = LogId {
            stream: "acme/c-1".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let m = serde_json::json!({ "role": "user", "content": "a secret" });
        append_spans(&node, &log, 0, &[call_span(1, &[m], &[])]).await;
        let now = crate::store::now_ms();
        node.export_pass_at(now).await.unwrap();
        let url = format!("file://{}", table.path().display());
        let count = |t: &'static str| {
            let url = format!("{url}/{t}");
            async move { live_files(&url).await.unwrap().len() }
        };
        assert_eq!((count("spans").await, count("messages").await), (1, 1));
        node.export_pass_at(now + AGE + 1_000).await.unwrap();
        assert_eq!(
            (count("spans").await, count("messages").await),
            (0, 1),
            "the span expired"
        );
        node.export_pass_at(now + AGE + DAY_MS + 1_000)
            .await
            .unwrap();
        assert_eq!(count("messages").await, 0, "its messages, a day after");
    }

    /// Why (review of an earlier change): an E4 table where E5 writes its two (`<scope>/_delta_log`, whose
    /// VACUUM would delete them) is refused by name, nothing written.
    #[cfg(feature = "agents")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_e4_table_where_e5_writes_is_refused() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let log = table.path().join("_delta_log");
        std::fs::create_dir_all(&log).unwrap();
        std::fs::write(log.join(format!("{:020}.json", 0)), b"{}\n").unwrap();
        let node = open_traces(data.path(), table.path()).await;
        let e = node
            .export_pass_at(crate::store::now_ms())
            .await
            .unwrap_err();
        assert!(format!("{e:#}").contains("made before E5"), "{e:#}");
        assert!(!table.path().join("spans").exists() && !table.path().join("messages").exists());
    }

    /// Why (mutants of an earlier change): what waits is counted with its messages, each its content and
    /// 64 bytes, as its payload and key are: what triggers a commit at `target_file_bytes`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_waits_is_counted_with_its_messages() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[(
                "s",
                StreamConfig {
                    export: true,
                    ..Default::default()
                },
            )],
            serde_json::json!({}),
        )
        .await;
        let x = node.exporter.as_ref().unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let mut r = row(&log, 0, 1, 1, b"key".to_vec(), b"payload".to_vec());
        r.messages = vec![
            Message {
                hash: 1,
                role: None,
                content: "abcd".into(),
                first_seen_ns: 0,
                conversation_id: None
            };
            2
        ];
        let mut st = State::default();
        x.hold(vec![r], 7, &mut st);
        assert_eq!(st.bytes, (7 + 3 + 64) + 2 * (4 + 64));
    }

    /// Why (E5, the ExportCompact model's `live_check`): a node's compaction refused because
    /// another node committed meanwhile reads the versions it missed, and finding a file it
    /// merges no longer live (the other node merged it) drops its own merge: each span and
    /// message stays once.
    #[cfg(feature = "agents")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_compaction_whose_files_another_node_merged_is_dropped() {
        let (a, b, table) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let class = StreamConfig {
            export: true,
            extents: true,
            ..Default::default()
        };
        let open = |dir: std::path::PathBuf, files: u64| {
            let (class, table) = (class.clone(), table.path().to_path_buf());
            async move {
                // (the files merged stay in the store their grace, as by default)
                let more = serde_json::json!({ "kind": "otel_traces", "compact_files": files, "compact_grace_ms": 60_000 });
                open_with(&dir, &table, None, &[("acme/*", class)], more).await
            }
        };
        let (na, nb) = (
            open(a.path().into(), 0).await,
            open(b.path().into(), 3).await,
        );
        let m = |t: &str| serde_json::json!({ "role": "user", "content": t });
        for n in 1..=3u64 {
            let log = LogId {
                stream: "acme/c-1".into(),
                writer: format!("w{n}"),
                epoch: 1,
            };
            for node in [&na, &nb] {
                append_spans(node, &log, 0, &[call_span(n, &[m(&format!("q{n}"))], &[])]).await;
            }
            // (A commits the first two; B the third, then merges all three of each table)
            let node = if n < 3 { &na } else { &nb };
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
        }
        let url = format!("file://{}", table.path().display());
        assert_eq!(
            live_files(&format!("{url}/spans")).await.unwrap().len(),
            1,
            "B merged"
        );
        // (A, its tables two files a partition, merges them: refused, caught up, dropped)
        let x = na.exporter.as_ref().unwrap();
        let mut states = x.state.lock().await;
        let st = states.get_mut("_").unwrap();
        for messages in [false, true] {
            let t = if messages {
                st.mtable.as_ref()
            } else {
                st.table.as_ref()
            };
            let picked: Vec<(String, File)> = t
                .unwrap()
                .files
                .iter()
                .map(|(p, f)| (p.clone(), f.clone()))
                .collect();
            assert_eq!(picked.len(), 2, "A's view, before B's merge");
            let dir = picked[0].0.rsplit_once('/').unwrap().0.to_string();
            x.merge(&na, st, messages, &dir, picked, crate::store::now_ms())
                .await
                .unwrap();
        }
        drop(states);
        assert_eq!(live_files(&format!("{url}/spans")).await.unwrap().len(), 1);
        assert_eq!(
            live_files(&format!("{url}/messages")).await.unwrap().len(),
            1
        );
        let (got, _) = trace_tables(table.path()).await;
        assert_eq!(got.len(), 3, "each span once");
    }

    /// Why (E5, the ExportCompact model's `live_check`, on every build): a compaction refused
    /// because another node committed meanwhile reads the versions it missed, and finding a
    /// file it merges no longer live (the other node merged it) drops its own merge.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_merge_of_files_another_node_merged_is_dropped() {
        let (a, b, table) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let classes = [(
            "s",
            StreamConfig {
                export: true,
                ..Default::default()
            },
        )];
        let more =
            |files: u64| serde_json::json!({ "compact_files": files, "compact_grace_ms": 60_000 });
        let na = open_with(a.path(), table.path(), None, &classes, more(0)).await;
        let nb = open_with(b.path(), table.path(), None, &classes, more(3)).await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        for seq in 0..3u64 {
            let b = Batch::encode(&log, seq, &[(seq + 1, b"e")]).unwrap();
            for node in [&na, &nb] {
                assert!(node.append(1, b.clone()).await.is_success());
            }
            // (A commits the first two; B the third, then merges all three)
            let node = if seq < 2 { &na } else { &nb };
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
        }
        let url = format!("file://{}", table.path().display());
        assert_eq!(live_files(&url).await.unwrap().len(), 1, "B merged");
        let x = na.exporter.as_ref().unwrap();
        let mut states = x.state.lock().await;
        let st = states.get_mut("_").unwrap();
        let picked: Vec<(String, File)> = (st.table.as_ref().unwrap().files.iter())
            .map(|(p, f)| (p.clone(), f.clone()))
            .collect();
        assert_eq!(picked.len(), 2, "A's view, before B's merge");
        let dir = picked[0].0.rsplit_once('/').unwrap().0.to_string();
        // (first overtaken by a delete: dropped before its commit, the table as it was)
        x.faults.lock().overtaken = 1;
        let now = crate::store::now_ms();
        x.merge(&na, st, false, &dir, picked.clone(), now)
            .await
            .unwrap();
        assert_eq!(st.table.as_ref().unwrap().files.len(), 2, "no commit");
        x.merge(&na, st, false, &dir, picked, crate::store::now_ms())
            .await
            .unwrap();
        drop(states);
        assert_eq!(live_files(&url).await.unwrap().len(), 1);
        let mut seqs: Vec<u64> = scan(&url).await.unwrap().iter().map(|r| r.1.seq).collect();
        seqs.sort();
        assert_eq!(seqs, [0, 1, 2], "each event once");
    }

    /// Why (mutants of an earlier change's review, the ExportCompact model's `recheck`): a node whose pass
    /// chose a span's messages against a messages table another node has since changed for
    /// its conversation (a delete that reached the other node first removed the file it named)
    /// refuses its spans commit and reads the tables again: the span then names messages
    /// there.
    #[cfg(feature = "agents")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_spans_commit_after_another_node_removed_its_messages_is_read_again() {
        let (a, b, table) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let (na, nb) = (
            open_traces(a.path(), table.path()).await,
            open_traces(b.path(), table.path()).await,
        );
        let m0 = serde_json::json!({ "role": "user", "content": "first" });
        let log = |w: &str, epoch| LogId {
            stream: "acme/c-1".into(),
            writer: w.into(),
            epoch,
        };
        let span1 = call_span(1, std::slice::from_ref(&m0), &[]);
        for node in [&na, &nb] {
            append_spans(node, &log("w1", 1), 0, std::slice::from_ref(&span1)).await;
        }
        na.export_pass_at(crate::store::now_ms()).await.unwrap();
        // (the delete below epoch 2 reaches B: it removes the span and its messages' file)
        nb.deleted("acme/c-1", 2, crate::store::now_ms());
        nb.export_pass_at(crate::store::now_ms()).await.unwrap();
        // (A, its tables as they were, exports a span of epoch 3 naming the same message)
        append_spans(&na, &log("w3", 3), 0, &[call_span(3, &[m0], &[])]).await;
        let first = na.export_pass_at(crate::store::now_ms()).await;
        assert!(format!("{:#}", first.unwrap_err()).contains("committed by another node"));
        na.export_pass_at(crate::store::now_ms()).await.unwrap();
        let (got, _) = trace_tables(table.path()).await;
        assert_eq!(
            got.iter().map(|g| g.0.as_str()).collect::<Vec<_>>(),
            [format!("{:016x}", 3)]
        );
    }

    /// Why (mutants of an earlier change's review): a messages file of spans at the floor's epoch is live,
    /// and merged as any other.
    #[cfg(feature = "agents")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn messages_at_the_floor_s_epoch_are_merged() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = open_traces(data.path(), table.path()).await;
        let m = |t: &str| serde_json::json!({ "role": "user", "content": t });
        // (a delete below epoch 1: nothing of the stream is below it)
        node.deleted("acme/c-1", 1, crate::store::now_ms());
        for n in 1..=2u64 {
            let log = LogId {
                stream: "acme/c-1".into(),
                writer: format!("w{n}"),
                epoch: 1,
            };
            append_spans(&node, &log, 0, &[call_span(n, &[m(&format!("q{n}"))], &[])]).await;
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
        }
        let url = format!("file://{}/messages", table.path().display());
        assert_eq!(live_files(&url).await.unwrap().len(), 1, "merged");
        assert_eq!(trace_tables(table.path()).await.0.len(), 2);
    }

    /// Why (mutants of an earlier change's review): a checkpoint keeps the tombstones of files removed
    /// within `compact_grace_ms`, as a reader of the version before still reads them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_checkpoint_keeps_the_tombstones_within_their_grace() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let classes = [(
            "s",
            StreamConfig {
                export: true,
                ..Default::default()
            },
        )];
        let more = serde_json::json!({ "compact_files": 2, "checkpoint_interval": 1, "compact_grace_ms": 60_000 });
        let node = open_with(data.path(), table.path(), None, &classes, more).await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        for seq in 0..2u64 {
            let b = Batch::encode(&log, seq, &[(seq + 1, b"e")]).unwrap();
            assert!(node.append(1, b).await.is_success());
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
        }
        let dir = table.path().join("_delta_log");
        let newest = (std::fs::read_dir(&dir).unwrap())
            .filter_map(|e| {
                let n = e.unwrap().file_name().into_string().unwrap();
                n.strip_suffix(".checkpoint.parquet")?.parse::<u64>().ok()
            })
            .max()
            .unwrap();
        let cp = std::fs::read(dir.join(format!("{newest:020}.checkpoint.parquet"))).unwrap();
        let t = Table::of_checkpoint(Bytes::from(cp), newest).unwrap();
        assert_eq!(
            (t.files.len(), t.removed.len()),
            (1, 2),
            "the merge's two, within grace"
        );
    }

    /// Why (E5): a conversation's messages are written once, its spans name them by hash in
    /// order and rebuild it, whatever passes, restarts, crashes between the two tables'
    /// commits or mid-compaction, and deletes come between; a message of a deleted file is
    /// written again for a later span that names it.
    #[cfg(feature = "agents")]
    #[test]
    fn the_trace_tables_take_the_reference_s_steps() {
        proptest!(ProptestConfig { cases: 16, ..ProptestConfig::default() }, |(steps in prop::collection::vec(call(), 1..12))| {
            tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap().block_on(run_traces(steps));
        });
    }

    /// Why (E5): the trace tables' files are laid out for the queries: sorted by conversation
    /// and start, a Bloom filter on trace_id and conversation_id (spans) and on hash and
    /// conversation_id (messages), each sized to its file (no megabyte filter a small file).
    #[cfg(feature = "agents")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_trace_tables_are_sorted_and_filtered_for_their_queries() {
        use parquet::file::reader::{FileReader, SerializedFileReader};
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = open_traces(data.path(), table.path()).await;
        let m = |t: &str| serde_json::json!({ "role": "user", "parts": [{ "type": "text", "content": t }] });
        let spans: Vec<serde_json::Value> = [3u64, 1, 2]
            .iter()
            .map(|&n| call_span(n, &[m("hi"), m(&format!("q{n}"))], &[]))
            .collect();
        let log = LogId {
            stream: "acme/c-1".into(),
            writer: "w".into(),
            epoch: 1,
        };
        append_spans(&node, &log, 0, &spans).await;
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let (got, _) = trace_tables(table.path()).await;
        assert_eq!(got.len(), 3);
        let files: Vec<String> = walk(table.path())
            .into_iter()
            .filter(|f| f.ends_with(".parquet") && !f.contains("_delta_log"))
            .collect();
        assert_eq!(files.len(), 2, "{files:?}");
        for f in files {
            let bytes = Bytes::from(std::fs::read(&f).unwrap());
            assert!(bytes.len() < 16 << 10, "{f}: {} bytes", bytes.len());
            let r = SerializedFileReader::new(bytes.clone()).unwrap();
            let schema = r.metadata().file_metadata().schema_descr();
            let bloom = |name: &str| {
                let i =
                    (0..schema.num_columns()).find(|&i| schema.column(i).path().string() == name);
                r.metadata()
                    .row_group(0)
                    .column(i.unwrap_or_else(|| panic!("{f}: no {name}")))
                    .bloom_filter_offset()
                    .is_some()
            };
            if f.contains("/messages/") {
                assert!(bloom("hash") && bloom("conversation_id"), "{f}");
                let rows = messages_of(bytes).unwrap();
                assert_eq!(rows.len(), 4, "hi once, and each question");
                let seen: Vec<i64> = rows.iter().map(|r| r.first_seen_ns).collect();
                assert!(seen.windows(2).all(|w| w[0] <= w[1]), "{seen:?}");
            } else {
                assert!(bloom("trace_id") && bloom("conversation_id"), "{f}");
                let x = node.exporter.as_ref().unwrap();
                let start = x
                    .cfg
                    .columns
                    .iter()
                    .position(|c| c.name == "start_time_unix_nano")
                    .unwrap();
                let starts: Vec<Option<Val>> = rows_of(bytes)
                    .unwrap()
                    .into_iter()
                    .map(|r| r.cols[start].clone())
                    .collect();
                let mut sorted = starts.clone();
                sorted.sort_by_key(|v| v.clone().and_then(Val::long));
                assert_eq!(starts, sorted);
            }
        }
        // (the messages table's schema names its files' columns and its partitions)
        {
            use parquet::file::reader::{FileReader, SerializedFileReader};
            let url = format!("file://{}/messages", table.path().display());
            let x =
                Exporter::open(&serde_json::from_value(serde_json::json!({ "url": url })).unwrap())
                    .unwrap();
            let t = x.read_log_table(&x.prefix).await.unwrap();
            let schema: serde_json::Value =
                serde_json::from_str(t.schema.as_ref().unwrap()).unwrap();
            let names: Vec<&str> = schema["fields"]
                .as_array()
                .unwrap()
                .iter()
                .map(|f| f["name"].as_str().unwrap())
                .collect();
            let f = walk(table.path())
                .into_iter()
                .find(|f| f.contains("/messages/topic="))
                .unwrap();
            let bytes = Bytes::from(std::fs::read(&f).unwrap());
            let r = SerializedFileReader::new(bytes).unwrap();
            let d = r.metadata().file_metadata().schema_descr();
            let mut want: Vec<String> = (0..d.num_columns())
                .map(|i| d.column(i).name().to_string())
                .collect();
            want.extend(["topic".into(), "dt".into()]);
            assert_eq!(names, want);
            // (its content, a few hundred bytes, one page: pages up to 8 MiB)
            let i = (0..d.num_columns())
                .find(|&i| d.column(i).name() == "content")
                .unwrap();
            let pages = r
                .get_row_group(0)
                .unwrap()
                .get_column_page_reader(i)
                .unwrap();
            let data = pages
                .filter(|p| p.as_ref().unwrap().page_type() == parquet::basic::PageType::DATA_PAGE)
                .count();
            assert_eq!(data, 1);
        }
        // (a partition's hashes let go once it is unwritten for a day)
        let x = node.exporter.as_ref().unwrap();
        let held = || async { x.state.lock().await.get("_").map_or(0, |s| s.known.len()) };
        assert_eq!(held().await, 1);
        node.export_pass_at(crate::store::now_ms() + DAY_MS - 60_000)
            .await
            .unwrap();
        assert_eq!(held().await, 1, "within the day");
        node.export_pass_at(crate::store::now_ms() + 2 * DAY_MS)
            .await
            .unwrap();
        assert_eq!(held().await, 0, "a day unwritten");
        // (a delete takes the conversation from both tables)
        node.delete_stream("acme/c-1").await.unwrap();
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let url = format!("file://{}", table.path().display());
        assert!(scan(&format!("{url}/spans")).await.unwrap().is_empty());
        assert!(
            scan_messages(&format!("{url}/messages"))
                .await
                .unwrap()
                .is_empty()
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 24, ..ProptestConfig::default() })]
        #[test]
        fn the_export_takes_the_reference_s_steps(steps in prop::collection::vec(step(), 1..14)) {
            tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap().block_on(run(steps));
        }
    }
}

/// The partition value decoder of a path read from the store never panics, and reads only
/// what `escape` writes.
#[cfg(kani)]
mod proofs {
    use super::*;

    /// The key partition's sanitiser, a byte at a time (`escape`, `key_dir`): a byte's escape
    /// holds no `/`, reads back as the byte, and starts with `%` exactly when it is one, so no
    /// byte's is a prefix of another's: a value's directory is the value's alone. (The `_`
    /// a reserved value gets, `key_value`, and the whole strings: `props`.)
    #[kani::proof]
    #[kani::unwind(5)]
    fn a_byte_s_escape_reads_back_and_holds_no_slash() {
        let c: u8 = kani::any();
        let (e, n) = escaped(c);
        assert!(!e[..n].contains(&b'/'));
        assert!((n == 3) == (e[0] == b'%'));
        assert!(unescaped(&e[..n]) == Ok((c, n)));
    }

    /// The directory decoder (`unescape`, a byte at a time): it never panics, on any bytes,
    /// and reads only what `escaped` writes, so one directory is one value.
    #[kani::proof]
    #[kani::unwind(5)]
    fn unescaped_never_panics_and_reads_only_what_escape_writes() {
        let b: [u8; 4] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= b.len());
        if let Ok((v, n)) = unescaped(&b[..len]) {
            let (e, m) = escaped(v);
            assert!(n == m && n <= len && e[..m] == b[..n]);
        }
    }
}
