//! MCP tasks (the `io.modelcontextprotocol/tasks` extension of the 2026-07-28 revision) kept
//! in owned streams, as `crates/models/src/tasks.rs` models them.
//!
//! - **A task is an owned stream** of the tenant's, `<prefix>mcp-tasks/<id>` (`stream_of`),
//!   of status records (`Record`): `working` first, with the request it runs (a re-drive runs
//!   it again), then a terminal one, `completed` with the tool's result, `failed` with the
//!   error, or `cancelled`. Its status is its last record (`fold`). A client that lost its
//!   connection, or whose gateway restarted, reads it again by its id from any gateway.
//! - **Who writes is who holds the newest claim.** The gateway that runs the tool (its
//!   driver) holds the claim it made. `tasks/cancel` claims the stream at a new epoch, which
//!   fences the driver, and appends `cancelled` only if the task has not ended
//!   (`Task::after_claim`): cancel racing completion ends one way, whichever append came first
//!   (the model's `fence` and `cancel_reads`).
//! - **A task whose driver went is driven again** (`redrive`): a `tasks/get` past its
//!   driver's deadline (`until`, the tool's own bound) and before its TTL claims the stream,
//!   reads it, and runs the tool again unless it has ended (`redrive_claims`,
//!   `redrive_reads`); a claim of a task that has not ended always takes it over, as it
//!   fenced the driver (`redrive_takes_over`). Only a token that may write its tasks' streams
//!   claims one. Only tools that may run twice are tasks (`TASK_TOOLS`): `wait` reads,
//!   `fork` is idempotent.
//! - **Past its TTL** a task that has not ended is ended `failed` by the next `tasks/get`
//!   (the spec: the server "MAY mark a task as failed" after it), and an ended one is deleted
//!   by the next request of a writer, which is answered "Task has expired" (`Task::gone`).
//!   Limitation: a task nobody asks of again keeps its stream; an operator gives
//!   `<prefix>mcp-tasks/` a stream class with `retention_ms` if tasks pile up.
//! - **A cancel of a task that has ended** is answered the empty ack: the 2026-07-28 text says
//!   nothing of it, and an ended task is a known one (its -32602 is for an id that is not).
use crate::a2a::rfc3339;
use crate::http::{Http, Refusal, Tenant, metered, most_owned, owner_refusal, refuse};
use crate::mcp::{Door, TaskOp, err, tool_result};
use hyper::StatusCode;
use icecore_client::owned::Owner;
use serde_json::{Value, json};
use std::sync::Arc;

/// The tools run as tasks, for a client that declares the extension: those that may run
/// twice, and that take long enough to be worth one.
pub const TASK_TOOLS: [&str; 2] = ["wait", "fork"];
/// How long a task is kept for its client, and how often to poll it.
pub const TTL_MS: u64 = 3_600_000;
pub const POLL_MS: u64 = 1_000;
/// The prefix of a task's stream under its tenant's.
pub const TASKS: &str = "mcp-tasks/";
/// A driver's deadline past its tool's own bound: a task driven longer than that is driven
/// again by the next `tasks/get`.
pub const DRIVE_MARGIN_MS: u64 = 5_000;
/// Bytes of a task's records read at most.
const RECORDS_BYTES: u32 = 64 << 20;

/// A task's record, as stored (one event of its stream, JSON tagged by `status`).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub enum Record {
    /// Its first: the request, when it was made, its TTL, and its driver's deadline.
    Created {
        tool: String,
        arguments: Value,
        at_ms: u64,
        ttl_ms: u64,
        until_ms: u64,
    },
    /// A re-drive, and its driver's deadline.
    Working {
        at_ms: u64,
        until_ms: u64,
    },
    Completed {
        at_ms: u64,
        result: Value,
    },
    Failed {
        at_ms: u64,
        error: Value,
    },
    Cancelled {
        at_ms: u64,
    },
}

impl Record {
    pub fn to_json(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a record is JSON")
    }

    /// The record of `bytes`; None if it is not one.
    pub fn parse(bytes: &[u8]) -> Option<Record> {
        serde_json::from_slice(bytes).ok()
    }
}

/// A task as its records say: the request, its times, its driver's deadline, and its end.
#[derive(Debug, Clone, PartialEq)]
pub struct Task {
    pub tool: String,
    pub arguments: Value,
    pub created_ms: u64,
    pub ttl_ms: u64,
    pub until_ms: u64,
    pub updated_ms: u64,
    /// The terminal record, if it has ended.
    pub end: Option<Record>,
}

/// The task its records make; None if the first is not `Created`, or one does not parse.
/// Records after the terminal one are not the task's (none is written: the model's
/// `OneTerminal`).
pub fn fold(records: &[Vec<u8>]) -> Option<Task> {
    let mut rs = records.iter().map(|r| Record::parse(r));
    let Some(Some(Record::Created {
        tool,
        arguments,
        at_ms,
        ttl_ms,
        until_ms,
    })) = rs.next()
    else {
        return None;
    };
    let mut t = Task {
        tool,
        arguments,
        created_ms: at_ms,
        ttl_ms,
        until_ms,
        updated_ms: at_ms,
        end: None,
    };
    for r in rs {
        match r? {
            _ if t.ended() => break,
            Record::Created { .. } => {}
            Record::Working { at_ms, until_ms } => (t.updated_ms, t.until_ms) = (at_ms, until_ms),
            end @ (Record::Completed { at_ms, .. }
            | Record::Failed { at_ms, .. }
            | Record::Cancelled { at_ms }) => {
                t.updated_ms = at_ms;
                t.end = Some(end);
            }
        }
    }
    Some(t)
}

impl Task {
    pub fn ended(&self) -> bool {
        self.end.is_some()
    }

    /// Its TTL has passed and it has not ended.
    pub fn expired(&self, now_ms: u64) -> bool {
        !self.ended() && now_ms >= self.created_ms.saturating_add(self.ttl_ms)
    }

    /// Its driver's deadline has passed, it has not ended and not expired: drive it again
    /// (the model's `Redrive`).
    pub fn redrive(&self, now_ms: u64) -> bool {
        !self.ended() && !self.expired(now_ms) && now_ms > self.until_ms
    }

    /// It ended, and its TTL has passed: deleted, and answered as expired.
    pub fn gone(&self, now_ms: u64) -> bool {
        self.ended() && now_ms >= self.created_ms.saturating_add(self.ttl_ms)
    }

    /// What a request that claimed the task does, the task as the claim read it (the model's
    /// `Cancel` and `Redrive`, `cancel_reads`, `redrive_reads`, `redrive_takes_over`).
    pub fn after_claim(&self, op: TaskOp, now_ms: u64) -> Action {
        match op {
            _ if self.ended() => Action::Stands,
            TaskOp::Cancel => Action::Append(Record::Cancelled { at_ms: now_ms }),
            _ if self.expired(now_ms) => Action::Append(Record::Failed {
                at_ms: now_ms,
                error: json!({ "code": err::INTERNAL, "message": "the task's TTL passed before it ended" }),
            }),
            _ => Action::Drive,
        }
    }

    /// The spec's `DetailedTask`, as `tasks/get` answers (and the `CreateTaskResult`, with
    /// `resultType: "task"`, as `tools/call` does).
    pub fn detailed(&self, id: &str) -> Value {
        let mut d = json!({
            "resultType": "complete",
            "taskId": id,
            "status": "working",
            "createdAt": rfc3339(self.created_ms),
            "lastUpdatedAt": rfc3339(self.updated_ms),
            "ttlMs": self.ttl_ms,
            "pollIntervalMs": POLL_MS,
        });
        match &self.end {
            None => {}
            Some(Record::Completed { result, .. }) => {
                (d["status"], d["result"]) = (json!("completed"), result.clone());
            }
            Some(Record::Failed { error, .. }) => {
                (d["status"], d["error"]) = (json!("failed"), error.clone());
            }
            Some(_) => d["status"] = json!("cancelled"),
        }
        d
    }
}

/// What a request that claimed a task does with it.
#[derive(Debug, Clone, PartialEq)]
pub enum Action {
    /// Leaves it as it stands: it has ended.
    Stands,
    /// Appends this record: `cancelled`, or `failed` past its TTL.
    Append(Record),
    /// Takes it over: appends `working` and runs its tool again.
    Drive,
}

/// The stream of task `id` of a tenant whose first prefix is `prefix`; None for an id that
/// is not one this gateway gives (32 lower-case hex digits).
pub fn stream_of(prefix: &str, id: &str) -> Option<String> {
    let hex = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
    (id.len() == 32 && id.bytes().all(hex)).then(|| format!("{prefix}{TASKS}{id}"))
}

/// The tenant may write its tasks' streams (`<prefix>mcp-tasks/`).
pub(crate) fn writes_tasks(tenant: &Tenant) -> bool {
    tenant
        .cfg
        .writes(&format!("{}{TASKS}", tenant.cfg.prefixes[0]))
}

/// A task's request refused, as a JSON-RPC error: its code, message and data.
type Unserved = (i64, String, Value);

/// What a request of task `t` answers: a cancel's empty ack, else the task.
fn answer(op: TaskOp, t: &Task, id: &str) -> Value {
    if op == TaskOp::Cancel {
        json!({})
    } else {
        t.detailed(id)
    }
}

fn not_found() -> Unserved {
    let why = "Failed to retrieve task: Task not found";
    (err::INVALID_PARAMS, why.into(), Value::Null)
}

/// Whether `bytes`, a record of task `stream`, fit an owner's event: else 413.
fn kept(stream: &str, bytes: &[u8]) -> Result<(), Refusal> {
    if bytes.len() > most_owned(stream) {
        return refuse(
            StatusCode::PAYLOAD_TOO_LARGE,
            "a task's record is too large",
        );
    }
    Ok(())
}

fn internal(r: Refusal) -> Unserved {
    (
        err::INTERNAL,
        "the task's stream did not answer".into(),
        json!({ "refusal": r.1 }),
    )
}

impl Http {
    /// `tools/call` of a task tool, for a client that has tasks (the model's `Create`): the
    /// task's stream claimed and its first record stored before the answer (the model's
    /// `durable_create`), then the tool run by this gateway (`drive`). The `CreateTaskResult`.
    pub(crate) async fn task_create(
        self: &Arc<Self>,
        tenant: &Arc<Tenant>,
        d: Door,
        tool: String,
        arguments: Value,
    ) -> Result<Value, Refusal> {
        let id = format!("{:032x}", rand::random::<u128>());
        let stream = stream_of(&tenant.cfg.prefixes[0], &id).expect("an id of ours");
        let now = icecore_client::now_ms();
        let rec = Record::Created {
            tool,
            arguments,
            at_ms: now,
            ttl_ms: TTL_MS,
            until_ms: now + self.bound(&d),
        };
        // too large to keep is said before a claim: whatever the node, and claiming nothing
        kept(&stream, &rec.to_json())?;
        let mut owner = self.task_claim(tenant, &stream).await?;
        self.task_append(tenant, &stream, &mut owner, &rec).await?;
        self.drive(tenant, stream, owner, d);
        let mut created = fold(&[rec.to_json()]).expect("a task").detailed(&id);
        created["resultType"] = json!("task");
        Ok(created)
    }

    /// `tasks/get`, `tasks/update` and `tasks/cancel` of task `id` of `tenant`.
    pub(crate) async fn task(
        self: &Arc<Self>,
        tenant: &Arc<Tenant>,
        op: TaskOp,
        id: &str,
    ) -> Result<Value, Unserved> {
        let stream = stream_of(&tenant.cfg.prefixes[0], id).ok_or_else(not_found)?;
        let t = fold(&self.task_records(tenant, &stream).await.map_err(internal)?)
            .ok_or_else(not_found)?;
        let now = icecore_client::now_ms();
        if t.gone(now) {
            // (its TTL passed after it ended: deleted by a writer, and expired to anyone)
            if writes_tasks(tenant) {
                self.client
                    .delete(&stream)
                    .await
                    .map_err(|e| internal(owner_refusal(&e)))?;
            }
            let why = "Failed to retrieve task: Task has expired";
            return Err((err::INVALID_PARAMS, why.into(), Value::Null));
        }
        match op {
            // no tool of this gateway asks for input: an update is taken, and changes nothing
            TaskOp::Update => return Ok(json!({})),
            TaskOp::Get if !t.expired(now) && !t.redrive(now) => return Ok(t.detailed(id)),
            _ => {}
        }
        // a token that may not write its tasks' streams claims none: a get answers as the task
        // stands, a cancel is refused
        if !writes_tasks(tenant) {
            return match op {
                TaskOp::Cancel => {
                    let refusal = json!({ "code": crate::http::code::FORBIDDEN });
                    let why = "this token may not cancel tasks";
                    Err((
                        err::INVALID_PARAMS,
                        why.into(),
                        json!({ "refusal": refusal }),
                    ))
                }
                _ => Ok(t.detailed(id)),
            };
        }
        // a cancel, a re-drive, an end past the TTL: the newest claim's, read as it stands
        // (the model's `Cancel` and `Redrive`): a claim of a task that has not ended takes it
        // over or ends it, never leaves it (`redrive_takes_over`: it fenced the driver)
        let mut owner = self.task_claim(tenant, &stream).await.map_err(internal)?;
        let held = owner.read(0, RECORDS_BYTES).await;
        let held = held.map_err(|e| internal(owner_refusal(&e)))?;
        let mut all: Vec<Vec<u8>> = held.into_iter().map(|(_, b)| b.to_vec()).collect();
        let t = fold(&all).ok_or_else(not_found)?;
        let rec = match t.after_claim(op, now) {
            Action::Stands => return Ok(answer(op, &t, id)),
            Action::Append(rec) => rec,
            Action::Drive => match crate::mcp::door(&t.tool, &t.arguments) {
                Ok(d) => {
                    let until_ms = now + self.bound(&d);
                    let rec = Record::Working {
                        at_ms: now,
                        until_ms,
                    };
                    self.task_append(tenant, &stream, &mut owner, &rec)
                        .await
                        .map_err(internal)?;
                    self.drive(tenant, stream, owner, d);
                    all.push(rec.to_json());
                    return Ok(answer(op, &fold(&all).expect("a task"), id));
                }
                Err(why) => Record::Failed {
                    at_ms: now,
                    error: json!({ "code": err::INVALID_PARAMS, "message": why }),
                },
            },
        };
        self.task_append(tenant, &stream, &mut owner, &rec)
            .await
            .map_err(internal)?;
        all.push(rec.to_json());
        Ok(answer(op, &fold(&all).expect("a task"), id))
    }

    /// Runs the tool of task `stream` on `tenant`'s behalf, and stores its answer as the
    /// task's end with `owner`, the claim it drives under: refused if a cancel or a re-drive
    /// claimed it since (the model's `Finish`, `fence`).
    fn drive(self: &Arc<Self>, tenant: &Arc<Tenant>, stream: String, mut owner: Owner, d: Door) {
        let (door, tenant) = (self.clone(), tenant.clone());
        tokio::spawn(async move {
            let answer = door.door_as(&tenant, d).await.map_err(|r| r.1);
            let at_ms = icecore_client::now_ms();
            let rec = Record::Completed {
                at_ms,
                result: tool_result(answer),
            };
            if let Err(Refusal(StatusCode::PAYLOAD_TOO_LARGE, _)) =
                door.task_append(&tenant, &stream, &mut owner, &rec).await
            {
                let error = json!({
                    "code": err::INTERNAL,
                    "message": "the tool's answer is larger than a task keeps: call it with no task",
                });
                let _ = (door.task_append(
                    &tenant,
                    &stream,
                    &mut owner,
                    &Record::Failed { at_ms, error },
                ))
                .await;
            }
        });
    }

    /// How long a driver of `d` may take: its tool's own bound, and a margin.
    fn bound(&self, d: &Door) -> u64 {
        let tool = match d {
            Door::Wait { timeout_ms, .. } => *timeout_ms,
            _ => self.fork_timeout.as_millis() as u64,
        };
        tool + DRIVE_MARGIN_MS
    }

    /// A claim of task `stream`, at a new epoch: within the tenant's quotas and rate, as a
    /// claim through the door is.
    async fn task_claim(&self, tenant: &Tenant, stream: &str) -> Result<Owner, Refusal> {
        self.admit(tenant, stream, crate::http::CLAIM_BYTES).await?;
        self.client.own(stream).await.map_err(|e| owner_refusal(&e))
    }

    /// `rec` appended to task `stream` by `owner`: within an owner's event, the tenant's quotas
    /// and rate and the door's room, and metered as its append.
    async fn task_append(
        &self,
        tenant: &Tenant,
        stream: &str,
        owner: &mut Owner,
        rec: &Record,
    ) -> Result<(), Refusal> {
        let bytes = rec.to_json();
        kept(stream, &bytes)?;
        self.admit(tenant, stream, bytes.len() as u64).await?;
        let _room = self.room(bytes.len()).await?;
        let time_us = icecore_client::now_ms() * 1000;
        owner
            .append(&[(time_us, &bytes)])
            .await
            .map_err(|e| owner_refusal(&e))?;
        // readable before anyone is answered (the model's `durable_create`)
        owner.told().await;
        metered(tenant, bytes.len(), bytes.len());
        Ok(())
    }

    /// Task `stream`'s records, as a reader of the tenant's reads them.
    async fn task_records(&self, tenant: &Tenant, stream: &str) -> Result<Vec<Vec<u8>>, Refusal> {
        let (mut out, mut cursor) = (vec![], String::new());
        loop {
            let (events, next) = self.read_as(tenant, stream, &cursor, RECORDS_BYTES).await?;
            if events.is_empty() {
                return Ok(out);
            }
            out.extend(events.into_iter().map(|e| e.payload.to_vec()));
            cursor = next;
        }
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    fn created(at: u64, until: u64) -> Record {
        Record::Created {
            tool: "wait".into(),
            arguments: json!({"stream": "acme/s"}),
            at_ms: at,
            ttl_ms: TTL_MS,
            until_ms: until,
        }
    }

    fn record() -> impl Strategy<Value = Record> {
        let ms = 0u64..1 << 45;
        prop_oneof![
            (ms.clone(), ms.clone(), "[a-z_]{1,8}", ".{0,10}").prop_map(|(a, u, t, s)| {
                Record::Created {
                    tool: t,
                    arguments: json!({ "s": s }),
                    at_ms: a,
                    ttl_ms: u / 2,
                    until_ms: u,
                }
            }),
            (ms.clone(), ms.clone()).prop_map(|(a, u)| Record::Working {
                at_ms: a,
                until_ms: u
            }),
            (ms.clone(), ".{0,10}").prop_map(|(a, s)| Record::Completed {
                at_ms: a,
                result: json!({ "r": s })
            }),
            (ms.clone(), ".{0,10}").prop_map(|(a, s)| Record::Failed {
                at_ms: a,
                error: json!({ "message": s })
            }),
            ms.prop_map(|a| Record::Cancelled { at_ms: a }),
        ]
    }

    proptest! {
        /// Why: a record is read back by any gateway, a restarted one too: it round-trips,
        /// and bytes that are not one are none.
        #[test]
        fn a_record_round_trips_and_other_bytes_are_none(
            r in record(), junk in proptest::collection::vec(any::<u8>(), 0..40),
        ) {
            prop_assert_eq!(Record::parse(&r.to_json()), Some(r));
            if let Some(p) = Record::parse(&junk) {
                prop_assert_eq!(Record::parse(&p.to_json()), Some(p));
            }
        }

        /// Why: a task's status is its records' (the model's reference): `Created` first,
        /// its end the first terminal record, its driver's deadline the newest `Working`'s,
        /// and anything else is no task.
        #[test]
        fn a_task_is_what_its_records_say(rs in proptest::collection::vec(record(), 0..6)) {
            let bytes: Vec<Vec<u8>> = rs.iter().map(Record::to_json).collect();
            let got = fold(&bytes);
            let Some(Record::Created { tool, arguments, at_ms, ttl_ms, until_ms }) = rs.first().cloned()
            else {
                prop_assert_eq!(got, None);
                return Ok(());
            };
            let t = got.expect("a task");
            prop_assert_eq!((&t.tool, &t.arguments, t.created_ms, t.ttl_ms), (&tool, &arguments, at_ms, ttl_ms));
            let mut until = until_ms;
            let mut end = None;
            let mut updated = at_ms;
            for r in &rs[1..] {
                if end.is_some() {
                    break;
                }
                match r {
                    Record::Created { .. } => {}
                    Record::Working { at_ms, until_ms } => { until = *until_ms; updated = *at_ms; }
                    Record::Completed { at_ms, .. } | Record::Failed { at_ms, .. } | Record::Cancelled { at_ms } => {
                        end = Some(r.clone());
                        updated = *at_ms;
                    }
                }
            }
            prop_assert_eq!(t.until_ms, until);
            prop_assert_eq!(&t.end, &end);
            prop_assert_eq!(t.updated_ms, updated);
        }

        /// Why: the model's decisions at the code: a task is driven again only past its
        /// driver's deadline, before its TTL, and while it has not ended; past its TTL one that
        /// has not ended is expired; an ended one is neither.
        #[test]
        fn a_task_is_driven_again_or_expired_only_as_the_model_says(
            at in 0u64..1 << 40, until in 0u64..1 << 41, now in 0u64..1 << 42, ended in any::<bool>(),
        ) {
            let mut rs = vec![created(at, until).to_json()];
            if ended {
                rs.push(Record::Completed { at_ms: at, result: json!({}) }.to_json());
            }
            let t = fold(&rs).unwrap();
            let past_ttl = now >= at + TTL_MS;
            prop_assert_eq!(t.expired(now), !ended && past_ttl);
            prop_assert_eq!(t.redrive(now), !ended && !past_ttl && now > until);
        }

        /// Why: a task's id is the name of its stream under its tenant's prefix, and only an
        /// id this gateway gives names one (no other stream, nobody else's).
        #[test]
        fn a_task_s_id_names_its_stream_and_nothing_else(id in "[0-9a-f]{32}", other in ".{0,40}") {
            prop_assert_eq!(stream_of("acme/", &id), Some(format!("acme/{TASKS}{id}")));
            let ok = other.len() == 32 && other.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
            prop_assert_eq!(stream_of("acme/", &other).is_some(), ok);
        }
    }

    proptest! {
        /// Why: the model's rules at the code: a claim of a task that has ended leaves it as
        /// it stands (`cancel_reads`, `redrive_reads`); of one that has not, a cancel ends it,
        /// a claim past its TTL ends it `failed`, and any other takes it over, though its
        /// deadline has not passed (`redrive_takes_over`: it fenced the driver). An ended task
        /// past its TTL is gone.
        #[test]
        fn a_claim_takes_a_task_over_or_ends_it_as_the_model_says(
            at in 0u64..1 << 40, until in 0u64..1 << 41, now in 0u64..1 << 42,
            end in 0u8..4, op in 0u8..2,
        ) {
            let mut rs = vec![created(at, until).to_json()];
            let ended = end > 0;
            match end {
                1 => rs.push(Record::Completed { at_ms: at, result: json!({}) }.to_json()),
                2 => rs.push(Record::Failed { at_ms: at, error: json!({}) }.to_json()),
                3 => rs.push(Record::Cancelled { at_ms: at }.to_json()),
                _ => {}
            }
            let t = fold(&rs).unwrap();
            let op = if op == 0 { TaskOp::Get } else { TaskOp::Cancel };
            let past_ttl = now >= at + TTL_MS;
            let got = t.after_claim(op, now);
            match (ended, op) {
                (true, _) => prop_assert_eq!(got, Action::Stands),
                (false, TaskOp::Cancel) => prop_assert_eq!(got, Action::Append(Record::Cancelled { at_ms: now })),
                (false, _) if past_ttl => {
                    let failed = matches!(got, Action::Append(Record::Failed { .. }));
                    prop_assert!(failed, "{:?}", got);
                }
                (false, _) => prop_assert_eq!(got, Action::Drive),
            }
            prop_assert_eq!(t.gone(now), ended && past_ttl);
        }
    }

    /// Why: a deadline that has just come is not passed: a driver is given all of it.
    #[test]
    fn a_task_is_driven_again_only_once_its_deadline_has_passed() {
        let t = fold(&[created(1_000, 5_000).to_json()]).unwrap();
        assert!(!t.redrive(5_000));
        assert!(t.redrive(5_001));
    }

    /// Why: the spec's times are RFC 3339; a client parses them.
    #[test]
    fn a_time_is_rfc3339() {
        assert_eq!(rfc3339(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(rfc3339(951_782_400_000), "2000-02-29T00:00:00.000Z");
        assert_eq!(rfc3339(1_796_169_600_123), "2026-12-02T00:00:00.123Z");
        assert_eq!(rfc3339(4_102_444_799_999), "2099-12-31T23:59:59.999Z");
    }

    /// Why: what `tasks/get` answers is the spec's `DetailedTask`: a status, the times, the
    /// TTL and poll interval, and the tool's result inline once completed (its error once
    /// failed).
    #[test]
    fn a_task_says_what_the_spec_s_detailed_task_says() {
        let mut rs = vec![created(1_000, 5_000).to_json()];
        let t = fold(&rs).unwrap();
        let d = t.detailed("ab");
        assert_eq!(d["taskId"], "ab");
        assert_eq!(d["status"], "working");
        assert_eq!(d["resultType"], "complete");
        assert_eq!(
            (d["ttlMs"].as_u64(), d["pollIntervalMs"].as_u64()),
            (Some(TTL_MS), Some(POLL_MS))
        );
        assert_eq!(d["createdAt"], rfc3339(1_000));
        assert!(d.get("result").is_none());
        let result = json!({"content": [], "structuredContent": {"x": 1}, "isError": false});
        rs.push(
            Record::Completed {
                at_ms: 2_000,
                result: result.clone(),
            }
            .to_json(),
        );
        let d = fold(&rs).unwrap().detailed("ab");
        assert_eq!(
            (d["status"].clone(), d["result"].clone()),
            (json!("completed"), result)
        );
        assert_eq!(d["lastUpdatedAt"], rfc3339(2_000));
        rs.pop();
        rs.push(
            Record::Failed {
                at_ms: 2_000,
                error: json!({"code": -32603, "message": "m"}),
            }
            .to_json(),
        );
        let d = fold(&rs).unwrap().detailed("ab");
        assert_eq!(
            (d["status"].clone(), d["error"]["code"].clone()),
            (json!("failed"), json!(-32603))
        );
        rs.pop();
        rs.push(Record::Cancelled { at_ms: 2_000 }.to_json());
        assert_eq!(fold(&rs).unwrap().detailed("ab")["status"], "cancelled");
    }
}

#[cfg(test)]
mod model {
    use super::*;
    use crate::http::model::{ask_with, door, door_to};
    use std::net::SocketAddr;
    use std::time::Duration;

    /// A request of a client that declares the tasks extension, as `token`: the status and body.
    async fn ask(at: SocketAddr, token: &str, method: &str, params: Value) -> (u16, Value) {
        let mut params = params;
        params["_meta"] = json!({
            "io.modelcontextprotocol/protocolVersion": crate::mcp::MODERN,
            "io.modelcontextprotocol/clientCapabilities": {
                "extensions": { crate::mcp::TASKS_EXT: {} },
            },
        });
        let mut head = format!(
            "mcp-protocol-version: {}\r\nmcp-method: {method}\r\n",
            crate::mcp::MODERN
        );
        if let Some(n) = params["name"].as_str().or(params["taskId"].as_str()) {
            head.push_str(&format!("mcp-name: {n}\r\n"));
        }
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        ask_with(
            at,
            "POST",
            "/mcp",
            token,
            &head,
            body.to_string().as_bytes(),
        )
        .await
    }

    /// `wait` on `stream` as a task: its id.
    async fn waits(at: SocketAddr, stream: &str, timeout_ms: u64) -> String {
        let args = json!({"stream": stream, "timeout_ms": timeout_ms});
        let (status, said) = ask(
            at,
            "acme",
            "tools/call",
            json!({"name": "wait", "arguments": args}),
        )
        .await;
        assert_eq!(status, 200, "{said}");
        let r = &said["result"];
        assert_eq!(
            (r["resultType"].as_str(), r["status"].as_str()),
            (Some("task"), Some("working")),
            "{said}"
        );
        assert_eq!(r["ttlMs"].as_u64(), Some(TTL_MS), "{said}");
        r["taskId"].as_str().unwrap().to_string()
    }

    async fn get(at: SocketAddr, token: &str, id: &str) -> Value {
        let (status, said) = ask(at, token, "tasks/get", json!({"taskId": id})).await;
        assert_eq!(status, 200, "{said}");
        said
    }

    /// `tasks/get` until the task's status is not `working`, 15 s at most.
    async fn ended(at: SocketAddr, id: &str) -> Value {
        let end = crate::clock::now() + Duration::from_secs(15);
        loop {
            let t = get(at, "acme", id).await["result"].clone();
            if t["status"] != "working" || crate::clock::now() > end {
                return t;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Task `id`'s records as its stream holds them (a plain read through the door), with the
    /// time each was stored, in microseconds.
    async fn records(at: SocketAddr, id: &str) -> Vec<(Record, u64)> {
        let path = format!("/v1/streams/acme/{TASKS}{id}/events");
        let (status, page) = ask_with(at, "GET", &path, "acme", "", b"").await;
        assert_eq!(status, 200, "{page}");
        let events = page["events"].as_array().unwrap();
        let rec = |e: &Value| Record::parse(e["text"].as_str().unwrap().as_bytes()).unwrap();
        events
            .iter()
            .map(|e| (rec(e), e["time_us"].as_u64().unwrap()))
            .collect()
    }

    async fn append(at: SocketAddr, stream: &str, body: &[u8]) {
        let path = format!("/v1/streams/{stream}/events");
        assert_eq!(ask_with(at, "POST", &path, "acme", "", body).await.0, 200);
    }

    /// Why: a task's status and result are kept in its stream: the tool's answer once it
    /// ends, read by any gateway of the cluster (another one here, as a restarted one would),
    /// and by nobody else's token; a task this gateway did not give is not found.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_task_s_result_is_kept_in_its_stream() {
        let (at, node, _dir) = door(|_| {}).await;
        let before = icecore_client::now_ms();
        let id = waits(at, "acme/t", 20_000).await;
        assert_eq!(get(at, "acme", &id).await["result"]["status"], "working");
        // its first record: the request, and its driver's deadline the tool's bound and a margin
        let (first, time_us) = records(at, &id).await[0].clone();
        let Record::Created {
            tool,
            at_ms,
            until_ms,
            ..
        } = first
        else {
            panic!("{first:?}")
        };
        assert_eq!(
            (tool.as_str(), until_ms - at_ms),
            ("wait", 20_000 + DRIVE_MARGIN_MS)
        );
        let after = icecore_client::now_ms();
        assert!(
            (before..=after).contains(&at_ms) && (before * 1000..=after * 1000).contains(&time_us)
        );
        append(at, "acme/t", b"news").await;
        let t = ended(at, &id).await;
        assert_eq!(t["status"], "completed", "{t}");
        assert_eq!(
            t["result"]["structuredContent"]["events"][0]["text"], "news",
            "{t}"
        );
        assert_eq!(t["result"]["isError"], false, "{t}");
        // another gateway, with nothing of the task in its memory
        let (_other, at2) = door_to(node.cfg.listen_tcp.unwrap(), |_| {}).await;
        assert_eq!(get(at2, "acme", &id).await["result"], t);
        // not another tenant's, nor an id never given
        for (token, id) in [
            ("bolt", id.as_str()),
            ("acme", "0123456789abcdef0123456789abcdef"),
            ("acme", "x"),
        ] {
            let said = get(at, token, id).await;
            assert_eq!(
                said["error"]["code"],
                crate::mcp::err::INVALID_PARAMS,
                "{token} {id}: {said}"
            );
        }
        // an update of a task that asks for nothing is taken, and changes nothing
        let (status, said) = ask(
            at,
            "acme",
            "tasks/update",
            json!({"taskId": id, "inputResponses": {}}),
        )
        .await;
        assert_eq!(
            (status, said["result"]["resultType"].as_str()),
            (200, Some("complete")),
            "{said}"
        );
        assert!(
            said["result"].get("status").is_none(),
            "an ack, not the task: {said}"
        );
        assert_eq!(get(at, "acme", &id).await["result"], t);
        assert_eq!(records(at, &id).await.len(), 2);
    }

    /// Why: cancel racing completion ends one way (the model's `fence`, `cancel_reads`): a
    /// task cancelled first stays cancelled though its tool then finds news; one that ended
    /// first stays as it ended though a cancel comes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cancel_racing_completion_ends_the_task_one_way() {
        let (at, _node, _dir) = door(|_| {}).await;
        let id = waits(at, "acme/c1", 20_000).await;
        let (status, said) = ask(at, "acme", "tasks/cancel", json!({"taskId": id})).await;
        assert_eq!(
            (status, said["result"]["resultType"].as_str()),
            (200, Some("complete")),
            "{said}"
        );
        assert_eq!(get(at, "acme", &id).await["result"]["status"], "cancelled");
        append(at, "acme/c1", b"late").await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(get(at, "acme", &id).await["result"]["status"], "cancelled");
        let id = waits(at, "acme/c2", 20_000).await;
        append(at, "acme/c2", b"first").await;
        let t = ended(at, &id).await;
        assert_eq!(t["status"], "completed", "{t}");
        let (status, _) = ask(at, "acme", "tasks/cancel", json!({"taskId": id})).await;
        assert_eq!(status, 200);
        assert_eq!(get(at, "acme", &id).await["result"], t);
        // and its stream holds nothing after its end: no `cancelled`, no `working` again
        let rs = records(at, &id).await;
        assert_eq!(rs.len(), 2, "{rs:?}");
        assert!(matches!(rs[1].0, Record::Completed { .. }), "{rs:?}");
    }

    /// The node's client, as a gateway's driver would be: to write a task's stream by hand.
    fn client(node: &icecore_node::node::LocalNode) -> icecore_client::Client {
        let at = format!("tcp://{}", node.cfg.listen_tcp.unwrap());
        icecore_client::Client::connect_with_timeout(&[at], "tok", Duration::from_secs(2)).unwrap()
    }

    /// Why: a task whose driver went (its gateway died, here a stream left as one leaves it:
    /// `Created` and nothing after, its deadline passed) is driven again by the next
    /// `tasks/get` and ends with the tool's answer (the model's `Redrive`); one past its TTL is
    /// ended `failed`, and stays so.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_task_whose_driver_went_is_driven_again_or_failed_past_its_ttl() {
        let (at, node, _dir) = door(|_| {}).await;
        let c = client(&node);
        let now = icecore_client::now_ms();
        let left = |id: &str, at_ms: u64| {
            let rec = Record::Created {
                tool: "wait".into(),
                arguments: json!({"stream": "acme/r", "timeout_ms": 200}),
                at_ms,
                ttl_ms: TTL_MS,
                until_ms: at_ms + 1,
            };
            let (c, id) = (&c, id.to_string());
            async move {
                let mut o = c.own(&stream_of("acme/", &id).unwrap()).await.unwrap();
                o.append(&[(0, &rec.to_json())]).await.unwrap();
                o.told().await;
            }
        };
        // (and one whose arguments are no request of its tool any more: ended `failed`)
        let rec = Record::Created {
            tool: "wait".into(),
            arguments: json!({}),
            at_ms: now - 10,
            ttl_ms: TTL_MS,
            until_ms: now - 9,
        };
        let mut o = c
            .own(&stream_of("acme/", &"3".repeat(32)).unwrap())
            .await
            .unwrap();
        o.append(&[(0, &rec.to_json())]).await.unwrap();
        o.told().await;
        let t = get(at, "acme", &"3".repeat(32)).await["result"].clone();
        assert_eq!(
            (t["status"].as_str(), t["error"]["code"].as_i64()),
            (Some("failed"), Some(err::INVALID_PARAMS)),
            "{t}"
        );
        let gone = "00000000000000000000000000000001";
        left(gone, now - 10).await;
        let t = ended(at, gone).await;
        assert_eq!(
            (
                t["status"].as_str(),
                t["result"]["structuredContent"]["events"]
                    .as_array()
                    .map(Vec::len)
            ),
            (Some("completed"), Some(0)),
            "{t}"
        );
        // driven again: its `working` record's deadline the tool's bound and a margin
        let rs = records(at, gone).await;
        let Record::Working { at_ms, until_ms } = rs[1].0 else {
            panic!("{rs:?}")
        };
        assert_eq!(until_ms - at_ms, 200 + DRIVE_MARGIN_MS);
        let old = "00000000000000000000000000000002";
        left(old, now - TTL_MS - 10).await;
        let t = get(at, "acme", old).await["result"].clone();
        assert_eq!(t["status"], "failed", "{t}");
        assert!(t["error"]["message"].is_string(), "{t}");
        // ended past its TTL: the next request deletes its stream and says it expired, and
        // then it is not found
        let said = get(at, "acme", old).await;
        assert_eq!(said["error"]["code"], err::INVALID_PARAMS, "{said}");
        assert_eq!(
            said["error"]["message"],
            "Failed to retrieve task: Task has expired"
        );
        assert!(records(at, old).await.is_empty());
        let said = get(at, "acme", old).await;
        assert_eq!(
            said["error"]["message"], "Failed to retrieve task: Task not found",
            "{said}"
        );
    }

    /// Why: a token that may not write its tasks' streams claims none (found by review: a
    /// read-only key cancelled tasks and re-ran their tools): its `tasks/get` of a task past its
    /// driver's deadline answers it as it stands, and its `tasks/cancel` is refused; the stream
    /// is left as it was, and a writer's `tasks/get` then drives it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_read_only_token_claims_no_task() {
        let (at, node, _dir) = door(|_| {}).await;
        let now = icecore_client::now_ms();
        let id = "0000000000000000000000000000000a";
        let rec = Record::Created {
            tool: "wait".into(),
            arguments: json!({"stream": "acme/ro", "timeout_ms": 200}),
            at_ms: now - 10,
            ttl_ms: TTL_MS,
            until_ms: now - 9,
        };
        let c = client(&node);
        let mut o = c.own(&stream_of("acme/", id).unwrap()).await.unwrap();
        o.append(&[(0, &rec.to_json())]).await.unwrap();
        o.told().await;
        assert_eq!(
            get(at, "acme-reads", id).await["result"]["status"],
            "working"
        );
        let (_, said) = ask(at, "acme-reads", "tasks/cancel", json!({"taskId": id})).await;
        assert_eq!(said["error"]["code"], err::INVALID_PARAMS, "{said}");
        assert_eq!(
            said["error"]["data"]["refusal"]["code"], "forbidden",
            "{said}"
        );
        assert_eq!(records(at, id).await.len(), 1);
        assert_eq!(ended(at, id).await["status"], "completed");
    }

    /// Why: a task's answer too large for its stream ends it `failed`, saying why, rather than
    /// leaving it working for ever; a request too large to keep is the tool's error.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_answer_or_a_request_too_large_to_keep_is_said() {
        let (at, _node, _dir) = door(|_| {}).await;
        append(at, "acme/big", &vec![b'a'; 4 << 20]).await;
        let id = waits(at, "acme/big", 20_000).await;
        let t = ended(at, &id).await;
        assert_eq!(
            t["status"],
            "failed",
            "{}",
            &t.to_string()[..200.min(t.to_string().len())]
        );
        assert!(
            t["error"]["message"].as_str().unwrap().contains("larger"),
            "{t}"
        );
        let args = json!({"stream": "acme/s", "junk": "x".repeat(5 << 20)});
        let (status, said) = ask(
            at,
            "acme",
            "tools/call",
            json!({"name": "wait", "arguments": args}),
        )
        .await;
        let r = &said["result"];
        assert_eq!(
            (status, r["isError"].as_bool()),
            (200, Some(true)),
            "{}",
            r["structuredContent"]
        );
        assert_eq!(
            r["structuredContent"]["code"],
            crate::http::code::TOO_LARGE,
            "{}",
            r["structuredContent"]
        );
    }

    /// Why: a request too large to keep is refused before its task's stream is claimed: it is
    /// `too_large` whatever the node, never `unavailable` (a 503 a client asks again, for ever),
    /// nor a claim of a stream that keeps nothing (an earlier change's CI, run 47779871296: a claim slow
    /// past the door's timeout said `unavailable` to a request that could never be kept).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_request_too_large_to_keep_is_said_with_no_node() {
        let (_none, at) = door_to("127.0.0.1:1".parse().unwrap(), |_| {}).await;
        let args = json!({"stream": "acme/s", "junk": "x".repeat(5 << 20)});
        let (status, said) = ask(
            at,
            "acme",
            "tools/call",
            json!({"name": "wait", "arguments": args}),
        )
        .await;
        let r = &said["result"];
        assert_eq!((status, r["isError"].as_bool()), (200, Some(true)));
        assert_eq!(
            r["structuredContent"]["code"],
            crate::http::code::TOO_LARGE,
            "{}",
            r["structuredContent"]
        );
    }

    /// Why: a token that cannot write its tasks' streams gets the tool's answer itself, not a
    /// task it could not keep; with no node to keep it, a task is the tool's error and a
    /// `tasks/get` says the stream did not answer (-32603), neither one a task that is not.
    /// A driver's deadline is its tool's own bound and a margin.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn no_task_is_given_that_cannot_be_kept() {
        let (at, _node, _dir) = door(|_| {}).await;
        let args = json!({"stream": "acme/s", "timeout_ms": 10});
        let (_, said) = ask(
            at,
            "acme-reads",
            "tools/call",
            json!({"name": "wait", "arguments": args.clone()}),
        )
        .await;
        let r = &said["result"];
        assert_eq!(
            (r["resultType"].as_str(), r["isError"].as_bool()),
            (Some("complete"), Some(false)),
            "{said}"
        );
        let (none, at) = door_to("127.0.0.1:1".parse().unwrap(), |_| {}).await;
        let (_, said) = ask(
            at,
            "acme",
            "tools/call",
            json!({"name": "wait", "arguments": args}),
        )
        .await;
        assert_eq!(said["result"]["isError"], true, "{said}");
        let said = get(at, "acme", &"4".repeat(32)).await;
        assert_eq!(said["error"]["code"], err::INTERNAL, "{said}");
        assert!(
            said["error"]["data"]["refusal"]["code"].is_string(),
            "{said}"
        );
        let claim = Door::Claim {
            stream: "acme/x".into(),
        };
        assert_eq!(
            none.bound(&claim),
            none.fork_timeout.as_millis() as u64 + DRIVE_MARGIN_MS
        );
        let wait = Door::Wait {
            stream: "acme/x".into(),
            cursor: String::new(),
            timeout_ms: 7,
        };
        assert_eq!(none.bound(&wait), 7 + DRIVE_MARGIN_MS);
    }

    /// Why: a task's record of exactly the most an owner's event holds is kept; one byte more
    /// is the tool's error (`most_owned`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_record_at_the_most_an_owner_keeps_is_kept_and_one_byte_more_is_not() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut cfg = crate::http::model::one_node(dir.path());
        cfg.listen_tcp = Some(node_at);
        // (segments that take the largest owner's event: a node takes no batch past its own)
        cfg.segment_size = 16 << 20;
        let node = icecore_node::node::LocalNode::open(cfg).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (_door, at) = door_to(node_at, |_| {}).await;
        let most = most_owned(&stream_of("acme/", &"0".repeat(32)).unwrap());
        // the record's length but for the padding (its times are 13 digits, as now's)
        let rec = |pad: usize| Record::Created {
            tool: "wait".into(),
            arguments: json!({"stream": "acme/s", "timeout_ms": 10, "pad": "x".repeat(pad)}),
            at_ms: 1_000_000_000_000,
            ttl_ms: TTL_MS,
            until_ms: 1_000_000_005_010,
        };
        let pad = most - rec(0).to_json().len();
        assert_eq!(rec(pad).to_json().len(), most);
        for (pad, kept) in [(pad, true), (pad + 1, false)] {
            let args = json!({"stream": "acme/s", "timeout_ms": 10, "pad": "x".repeat(pad)});
            let (_, said) = ask(
                at,
                "acme",
                "tools/call",
                json!({"name": "wait", "arguments": args}),
            )
            .await;
            let r = &said["result"];
            assert_eq!(
                r["resultType"] == "task",
                kept,
                "{pad}: {}",
                r["structuredContent"]
            );
        }
    }
}
