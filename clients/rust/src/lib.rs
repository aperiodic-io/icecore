//! Icecore's Rust SDK.
//!
//! - [`Producer`]: batches events of one writer log, each with a dedup key (a Redpanda dedup
//!   fork's `redpanda-dedup-key`), and appends them durably on 2 nodes. A stream's producers all prefer
//!   the same node, so two producer replicas' copies of an event meet one dedup index. A failed
//!   append is retried with the same bytes on the next node, which is idempotent.
//! - [`Consumer`]: reads a stream from a cursor that is valid on every node, failing over between
//!   nodes; starts at a committed position, the beginning, the end or a time; commits.
//! - [`Client::latest`]: a compacted stream's newest value of every key.
//! - Events larger than a batch: a producer and a consumer that are both `set_chunked` carry an
//!   event of any size up to [`MAX_EVENT_BYTES`] as several events of the stream, each with a
//!   one-byte tag; the broker stores them as any others.
#![cfg_attr(
    feature = "agents",
    doc = "- Re-sent context stored once: a producer and a consumer that are both `set_extents` store an
  event as what it adds to what its writer log already holds ([`extents`]).
- Agents ([`agent`]): mailboxes, request/reply, sessions and checkpoints, as conventions
  over the above."
)]
//! - Owned streams ([`owned`], Enterprise; `Client::own`): one owner numbers a stream's events
//!   densely, and an owner that takes over stops the one it supersedes at its next batch.
#![forbid(unsafe_code)]

#[cfg(feature = "agents")]
pub mod agent;
mod clock;
pub mod owned;
#[cfg(feature = "testkit")]
pub mod testkit;

// (the wire crate's modules, the crate's own: its API re-exports only the items below)
#[cfg(feature = "agents")]
use icecore_wire::extents;
use icecore_wire::{chunks, client as mesh, cursor, proto, rpc, transport};

#[cfg(feature = "agents")]
pub use extents::Extents;
pub use proto::{BatchCodec, LogId, Refused};

#[cfg(feature = "agents")]
use crate::chunks::{ABORT, tagged};
use crate::chunks::{Assembly, WHOLE, chunks};
pub use crate::chunks::{CHUNK_BYTES, MAX_EVENT_BYTES};

use crate::cursor::{FOLDED, cursor_from_wire, cursor_to_wire, position};
use crate::mesh::MeshClient;
use crate::proto::{Batch, Control, ControlResp, Kind};
use anyhow::{Context, bail};
use bytes::{Buf, Bytes};
use std::collections::BTreeMap;
use std::sync::Arc;

pub use crate::clock::epoch_nanos;
pub use crate::cursor::{Cursor, now_ms};
pub use crate::proto::Event;

/// What a call of the SDK failed with: a message and its causes (`{:#}` prints them all, and
/// `source` walks them). A node's refusal of an owner is `refused`; an error a caller passed
/// through the SDK (a fork's `charge`) comes back as itself (`downcast_ref`).
pub struct Error(anyhow::Error);

/// The SDK's result.
pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    /// The caller's own error, to return through the SDK (a fork's `charge`).
    pub fn new(e: impl std::error::Error + Send + Sync + 'static) -> Error {
        Error(e.into())
    }

    /// The error of type `E` this one is, or is caused by (one the caller passed through).
    pub fn downcast_ref<E>(&self) -> Option<&E>
    where
        E: std::fmt::Display + std::fmt::Debug + Send + Sync + 'static,
    {
        self.0.downcast_ref()
    }

    /// `downcast_ref`, by value: this error back if it is no `E`.
    pub fn downcast<E>(self) -> Result<E, Error>
    where
        E: std::fmt::Display + std::fmt::Debug + Send + Sync + 'static,
    {
        self.0.downcast().map_err(Error)
    }

    /// A node's refusal of an owner (`owned::Owner`, `Client::own`): fenced by a newer one, or
    /// the stream deleted below its epoch. An append is told so only when no node may hold it
    /// (`Owner::append`): else its outcome is unknown, and this is None.
    pub fn refused(&self) -> Option<&Refused> {
        self.downcast_ref()
    }

    /// A node refused an append (`Producer::sync`, `flush`): its batch is not stored, none of
    /// it, and the producer goes on in a new epoch of its writer without sending it again.
    /// Its events are lost unless the caller sends them again. Past it, the batches the producer
    /// had in flight in the same epoch are told refused too: stored or not, they lie past its
    /// gap, never read. Send their events again under new dedup ids: a copy past the gap may
    /// hold the old ones.
    pub fn append_refused(&self) -> bool {
        self.downcast_ref::<mesh::Refused>().is_some()
    }

    /// A batch whose outcome cannot be known, which the producer does not send again: refused
    /// after an attempt whose outcome was unknown (that attempt may be stored), or sent after
    /// such a batch in its epoch. Its events may be read once already, or never: sent again
    /// they may be stored twice, and under their old dedup ids a node may drop them for a copy
    /// no reader reads.
    pub fn outcome_unknown(&self) -> bool {
        self.downcast_ref::<OutcomeUnknown>().is_some()
    }

    /// The oldest batch's outcome unknown at its append deadline: the producer sends it again
    /// in its place, the oldest still, and tells no ack of a batch after it before it settles.
    pub fn still_in_flight(&self) -> bool {
        self.downcast_ref::<StillInFlight>().is_some()
    }

    /// Why a fork was refused (`owned::fork`, `Client::fork`).
    #[cfg(feature = "agents")]
    pub fn fork_refused(&self) -> Option<&owned::ForkRefused> {
        self.downcast_ref()
    }
}

/// `Error::outcome_unknown`.
#[derive(Debug)]
pub struct OutcomeUnknown(String);

impl std::fmt::Display for OutcomeUnknown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "append outcome unknown, not sent again: {}", self.0)
    }
}

impl std::error::Error for OutcomeUnknown {}

/// `Error::still_in_flight`.
#[derive(Debug)]
pub struct StillInFlight;

impl std::fmt::Display for StillInFlight {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("append outcome unknown so far, sent again")
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl std::fmt::Debug for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.0, f)
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

/// Batches a producer keeps waiting for their acks, within `MAX_IN_FLIGHT_BYTES`: one writer
/// log's throughput is its window over the round trip, so a log of small batches keeps many
/// (the Pipeline model in crates/models/src/client.rs takes any window).
pub const MAX_IN_FLIGHT: usize = 128;

/// Bytes of batches a producer keeps waiting for their acks (eight full batches).
pub const MAX_IN_FLIGHT_BYTES: usize = 8 * MAX_BATCH_BYTES;

/// Appends a producer may have unanswered before `flush` stops sending each batch at once:
/// past it, what `flush` is given joins one batch held until fewer are (or until it is full),
/// so a burst without linger goes as a few large batches, not thousands of tiny ones that
/// saturate the node. With none unanswered a `flush` sends at once. One, not 8: at 8 a burst's
/// first 8 flushes went as batches of one and steady state at rate × ack time / 8 events a
/// batch; 1 matched or beat 8 on every perf-gate row, low-load latency included.
pub const COALESCE_AT: usize = 1;

/// A dedup id as it travels: itself, up to `proto::MAX_KEY` bytes (an empty id stays empty:
/// never deduplicated), and a longer one its 16-byte xxh3.
///
/// Each node knows an id by a 64-bit digest, seeded by a secret of its own drawn at its start
///: two ids with the same digest within the window are one, and the later event is
/// dropped. With n ids in a stream's window a new one collides with probability about n / 2^64,
/// and no producer can craft a collision without the node's secret. Limitation: an id past
/// `MAX_KEY` is hashed here by a hash anyone computes; a cryptographic digest if ids that long
/// come from producers not trusted with the stream.
pub fn dedup_key(id: &[u8]) -> Vec<u8> {
    match id.len() <= proto::MAX_KEY {
        true => id.to_vec(),
        false => xxhash_rust::xxh3::xxh3_128(id).to_le_bytes().to_vec(),
    }
}

/// Events per batch before `send` asks for a flush (`Producer::is_full`).
pub const MAX_BATCH_EVENTS: usize = 4096;
/// Bytes per batch before `send` asks for a flush.
pub const MAX_BATCH_BYTES: usize = 1 << 20;
const _: () = assert!(
    2 * CHUNK_BYTES == MAX_BATCH_BYTES,
    "two chunks fill a batch"
);

/// A consumer asks again where its stream is this long after it last did: a list of nodes
/// that changed meanwhile moved the stream, and its old nodes pass requests on by then.
const NODES_AGE: std::time::Duration = std::time::Duration::from_secs(10);

/// Where a producer sends: one of the stream's nodes as the cluster has it (index, id), so an
/// append is taken there and not passed on: its first, so that a stream's producers meet one
/// dedup index; or, with no dedup window (`spread`: the stream and writer), the one a hash of
/// both gives (the Go SDK's), so that one node does not take every writer's appends. Nodes
/// that do not say (an older version, where every node holds every stream): the node a hash
/// of the name gives, of no known id.
fn home(
    its: anyhow::Result<Vec<(usize, u32)>>,
    hashed: usize,
    spread: Option<(&str, &str)>,
) -> (usize, u32) {
    let pick = |its: Vec<(usize, u32)>| match (spread, its.len()) {
        (_, 0) => None,
        (Some((stream, writer)), n) => {
            let key = format!("{stream}\0{writer}");
            Some(its[(xxhash_rust::xxh3::xxh3_64(key.as_bytes()) % n as u64) as usize])
        }
        _ => Some(its[0]),
    };
    (its.ok().and_then(pick)).unwrap_or((hashed, u32::MAX))
}

/// The nodes an append is hedged among (`MeshClient::append_to`, which tries them in order):
/// the stream's, from `start` (the producer's home) on if it is one of them, else in their
/// order; or every node from `start` on if the cluster does not say. A twin at a node that does
/// not hold the stream is passed on to the slow ones it was sent for.
fn tries(its: &[(usize, u32)], start: usize, n: usize) -> Arc<[usize]> {
    let at = its.iter().position(|m| m.0 == start).unwrap_or(0);
    match its.is_empty() {
        true => (0..n).map(|i| (start + i) % n).collect(),
        false => its[at..].iter().chain(&its[..at]).map(|m| m.0).collect(),
    }
}

/// An append sent to `home` was taken by another node: `home` is down, or no longer one of
/// the stream's nodes (the ack names the nodes that hold the batch, and the node that took
/// it is always one). The producer asks again where the stream is.
fn moved(home: (usize, u32), answered: usize, holders: u32) -> bool {
    // (a node of no known id is in no ack's list: only who answered tells)
    let left = 1u32
        .checked_shl(home.1)
        .is_some_and(|bit| holders & bit == 0);
    answered != home.0 || left
}

/// Nodes' answers of a compacted stream's newest values, merged: each key's newest by the
/// order its node answers with it (`Control::Latest`), the smaller value of two of one order
/// (a conflicting retry), and none of a writer log below the highest floor among the answers
/// (crates/models/src/latest.rs, `floors`), with that floor. An answer without its order (a node of
/// peer protocol 4, during an upgrade) is not merged by a guess: the first answer is then taken
/// alone, as before.
fn merge_latest(answers: Vec<LatestAnswer>) -> LatestAnswer {
    let unordered = |a: &LatestAnswer| a.1.len() != a.0.len();
    if answers.iter().any(unordered) {
        return answers.into_iter().next().unwrap_or_default();
    }
    let floor = answers.iter().map(|a| a.2).max().unwrap_or(0);
    let mut m: BTreeMap<Vec<u8>, (LatestOrder, Vec<u8>)> = BTreeMap::new();
    for (entries, order, _) in answers {
        for ((k, v), o) in entries.into_iter().zip(order) {
            // (below the floor: a deleted value, from a node behind the delete; of one order,
            // the smaller value, whichever node answered first)
            let newer = |x: &(LatestOrder, Vec<u8>)| x.0 < o || (x.0 == o && v < x.1);
            if o.2 >= floor && m.get(&k).is_none_or(newer) {
                m.insert(k, (o, v));
            }
        }
    }
    let (entries, order) = m.into_iter().map(|(k, (o, v))| ((k, v), o)).unzip();
    (entries, order, floor)
}

/// A node's answer to `Control::Latest`: its entries, their order, and its floor.
pub type LatestAnswer = (Vec<(Vec<u8>, Vec<u8>)>, Vec<LatestOrder>, u64);

/// A compacted value's order on its node, newest last: (time, writer, epoch, seq).
pub type LatestOrder = (u64, String, u64, u64);

/// A node's answer to `Control::Position`: the group's position, its record's order (one, or
/// none: no position, or a node of peer protocol 7), and its generation (0 from a node before
/// 9).
pub type PositionAnswer = (Option<proto::WireCursor>, Vec<LatestOrder>, u64);

/// The group's position from nodes' answers to `Control::Position` (the Resume model's
/// `quorum_read` and rule A, `ResumeLogs`' `LogFloor`): the join of those of the highest
/// generation (`join_positions`: per writer log the higher seq, less what is below its
/// writer's floor), each its node's own join, so the join of every commit those nodes hold;
/// under the newest order any of them says. An answer of no position says nothing of the others.
fn newest_position(answers: Vec<(usize, PositionAnswer)>) -> PositionAnswer {
    let held = answers
        .into_iter()
        .filter_map(|(_, (c, o, g))| Some((c?, o, g)));
    let joined = held.reduce(|(ac, ao, ag), (bc, bo, bg)| {
        let (g, c) = cursor::join_positions((ag, ac), (bg, bc));
        let order = match ag.cmp(&bg) {
            std::cmp::Ordering::Less => bo,
            std::cmp::Ordering::Greater => ao,
            std::cmp::Ordering::Equal => ao.into_iter().chain(bo).max().into_iter().collect(),
        };
        (c, order, g)
    });
    joined.map_or_else(Default::default, |(c, o, g)| (Some(c), o, g))
}

/// The nodes a consumer reads from, the one it last read from first: the stream's nodes,
/// or all `n` the client has if the cluster's nodes do not say which they are.
fn readers(its: anyhow::Result<Vec<(usize, u32)>>, n: usize, last: usize) -> Vec<usize> {
    let its = its.map(|its| its.into_iter().map(|n| n.0).collect());
    let mut its: Vec<usize> = its.unwrap_or_else(|_| (0..n).collect());
    let at = its.iter().position(|&i| i == last).unwrap_or(0);
    its.rotate_left(at);
    its
}

#[derive(Clone)]
pub struct Client {
    mc: Arc<MeshClient>,
    /// The nodes it was given (`connect`), the first of `mc`'s: a reopen reads these
    /// (`position`), not every node it learned since.
    given: usize,
    /// Each (group, stream)'s generation by rule A, as this client resumed or rewound it last
    /// (`commit`, `rewind`). Limitation: one per group a client commits to, for its life.
    generations: Arc<std::sync::Mutex<std::collections::HashMap<(String, String), u64>>>,
}

/// Where a new consumer starts.
#[derive(Clone, Debug)]
pub enum Start {
    Beginning,
    End,
    /// The first batch logged at or after this time (ms since the epoch).
    Time(u64),
    /// The group's committed position, or `or` if it has none.
    Committed {
        or: Box<Start>,
    },
}

/// Trusts the CA certificates in a PEM file for every `tls://` node this process connects to:
/// call it before `Client::connect` to a cluster that serves TLS.
pub fn trust_ca(ca: &std::path::Path) -> Result<()> {
    crate::transport::trust(ca).map_err(Error)
}

impl Client {
    /// `nodes`: `tcp://host:port` of every node, or `tls://host:port` (see `trust_ca`).
    pub fn connect(nodes: &[impl AsRef<str>], token: &str) -> Result<Client> {
        Self::connect_(nodes, token).map_err(Error)
    }

    fn connect_(nodes: &[impl AsRef<str>], token: &str) -> anyhow::Result<Client> {
        let addrs = nodes
            .iter()
            .map(|a| a.as_ref().parse())
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok(Client {
            given: addrs.len(),
            mc: MeshClient::new(addrs, token.into())?,
            generations: Default::default(),
        })
    }

    /// `connect`, with this long for a node to answer a request, where `connect` gives it
    /// 1.5 s: a node asked for one event of a large arena (`event`) reads the arena first. A
    /// request is given its bytes at 4 MB/s on top (a large append's batches: 4 s more for
    /// 16 MiB), and `Duration::MAX` waits for good.
    pub fn connect_with_timeout(
        nodes: &[impl AsRef<str>],
        token: &str,
        rpc_timeout: std::time::Duration,
    ) -> Result<Client> {
        Self::connect_with_timeout_(nodes, token, rpc_timeout).map_err(Error)
    }

    fn connect_with_timeout_(
        nodes: &[impl AsRef<str>],
        token: &str,
        rpc_timeout: std::time::Duration,
    ) -> anyhow::Result<Client> {
        let mut client = Self::connect_(nodes, token)?;
        let mc = Arc::get_mut(&mut client.mc).context("a client just made is shared")?;
        mc.rpc_timeout = rpc_timeout;
        Ok(client)
    }

    /// How long an append is tried on the nodes in turn before it fails with its outcome
    /// unknown, where `connect` gives it 30 s (a gateway answers its own client sooner).
    pub fn set_append_deadline(&mut self, deadline: std::time::Duration) -> Result<()> {
        self.set_append_deadline_(deadline).map_err(Error)
    }

    fn set_append_deadline_(&mut self, deadline: std::time::Duration) -> anyhow::Result<()> {
        let mc = Arc::get_mut(&mut self.mc).context("a client in use is shared")?;
        mc.append_deadline = deadline;
        Ok(())
    }

    /// How many frames of appends (`AppendMany`) a node may have unanswered, where `connect`
    /// gives 8: the appends waiting for it meanwhile go together in the next. 0 sends each
    /// alone, as a node of a version before it is sent them.
    pub fn set_append_window(&mut self, window: usize) -> Result<()> {
        self.set_append_window_(window).map_err(Error)
    }

    fn set_append_window_(&mut self, window: usize) -> anyhow::Result<()> {
        let mc = Arc::get_mut(&mut self.mc).context("a client in use is shared")?;
        mc.append_window = window;
        Ok(())
    }

    /// The node a stream's clients try first.
    fn preferred(&self, stream: &str) -> usize {
        (xxhash_rust::xxh3::xxh3_64(stream.as_bytes()) % self.mc.node_count() as u64) as usize
    }

    /// A control request to the first node that answers, from `start` round-robin.
    async fn control(&self, start: usize, c: &Control) -> anyhow::Result<(usize, ControlResp)> {
        let n = self.mc.node_count();
        let mut last = None;
        for i in 0..n {
            let node = (start + i) % n;
            match self.mc.control(node, c).await {
                Ok(r) => return Ok((node, r)),
                Err(e) => last = Some(e),
            }
        }
        Err(last.unwrap()).context("no node answered")
    }

    /// The cluster as this client reaches it, for a request the SDK has no call for (a
    /// gateway asks the nodes what a tenant's key opens).
    /// (feature `wire`: icecore-wire's API, under its own version and errors, not this crate's)
    #[cfg(feature = "wire")]
    pub fn mesh(&self) -> &Arc<MeshClient> {
        &self.mc
    }

    /// A writer log of `stream` named `writer`, with a new epoch (time-based) per producer.
    /// A writer name is one producer at a time: once a node stores a batch of the newer, it
    /// takes none of an older producer's (the CursorBound model in crates/models/src/cursor.rs, Fence).
    pub fn producer(&self, stream: &str, writer: &str) -> Producer {
        let epoch = crate::clock::epoch_nanos();
        self.producer_at(stream, writer, epoch, 0)
    }

    /// A producer of the writer log `(writer, epoch)` of `stream` whose next event takes
    /// sequence `next_seq`: for a caller that keeps the log's identity itself (the HTTP door
    /// sends a client's event under the client's key). Its batches are those of any producer
    /// sent the same events: a retry of them is a duplicate. A caller that resumes at an
    /// `(epoch, next_seq)` it saved must send a batch whose outcome was unknown again with the
    /// same events, or resume in a new epoch: other events under the same identity are a
    /// conflict, and the nodes may keep either one (docs/ARCHITECTURE.md, Guarantees).
    /// Two producers never share a writer and epoch.
    pub fn producer_at(&self, stream: &str, writer: &str, epoch: u64, next_seq: u64) -> Producer {
        Producer {
            client: self.clone(),
            log: LogId {
                stream: stream.into(),
                writer: writer.into(),
                epoch,
            },
            next_seq,
            events: vec![],
            bytes: 0,
            copies: self.mc.node_count().min(2) as u8,
            home: None,
            tries: Arc::new([]),
            moved: Default::default(),
            in_flight: Default::default(),
            flying_bytes: 0,
            unsure: false,
            flying: Default::default(),
            dedups: false,
            compress: Some(BatchCodec::Zstd),
            chunked: false,
            #[cfg(feature = "agents")]
            extents: None,
            refused: None,
            failed: None,
            open: false,
            gate: Default::default(),
            riders: 0,
        }
    }

    pub async fn consumer(&self, stream: &str, group: &str, start: Start) -> Result<Consumer> {
        self.consumer_(stream, group, start).await.map_err(Error)
    }

    async fn consumer_(&self, stream: &str, group: &str, start: Start) -> anyhow::Result<Consumer> {
        let cursor = self.resolve(stream, group, start).await?;
        let mut c = self.consumer_at(stream, cursor);
        c.group = Some(group.into());
        Ok(c)
    }

    /// A consumer from a cursor the caller kept (an archiver keeps it in its own checkpoints).
    pub fn consumer_at(&self, stream: &str, cursor: Cursor) -> Consumer {
        Consumer {
            client: self.clone(),
            stream: stream.into(),
            group: None,
            resume: cursor.clone(),
            cursor,
            fold_at: FOLD_AT,
            fold_after: crate::clock::now(),
            node: self.preferred(stream),
            nodes: None,
            chunked: None,
            deltas: false,
            #[cfg(feature = "agents")]
            extents: None,
            refused: None,
            seen: None,
            rebuilt: false,
            dedup_cap: DEDUP_MAX_ENTRIES,
        }
    }

    async fn resolve(&self, stream: &str, group: &str, start: Start) -> anyhow::Result<Cursor> {
        let at = |time_ms| Control::CursorAt {
            stream: stream.into(),
            time_ms,
        };
        let c = match start {
            Start::Beginning => return Ok(Cursor::new()),
            Start::End => return self.end_(stream).await,
            Start::Time(t) => at(t),
            Start::Committed { or } => match self.position_(group, stream).await?.0 {
                Some(w) => return Ok(cursor_from_wire(w, stream)),
                None => return Box::pin(self.resolve(stream, group, *or)).await,
            },
        };
        match self.control(self.preferred(stream), &c).await?.1 {
            ControlResp::Cursor {
                cursor: Some(w), ..
            } => Ok(cursor_from_wire(w, stream)),
            r => bail!("unexpected {r:?}"),
        }
    }

    /// `group`'s committed position on `stream` (`Start::Committed`), with its record's order
    /// (`ControlResp::Cursor`'s): what a door that is one node to its clients answers them (the
    /// gateway's frames door). Read from as many of the nodes this client was given as meet
    /// every two copies of a commit (`n - 1` of `n`), the newest by `newest_position` (the
    /// Resume model in crates/models/src/consumers.rs, `quorum_read`): one node, down while a
    /// commit was acknowledged and not yet repaired, answers an older one, or none. That holds
    /// when a commit is acknowledged on two nodes (`target_copies` 2 or more, in two failure
    /// domains; else on its node alone), and when that many answer: with fewer up, the newest
    /// of those that answer, no worse than one node's (a warning says so).
    pub async fn position(&self, group: &str, stream: &str) -> Result<PositionAnswer> {
        self.position_(group, stream).await.map_err(Error)
    }

    async fn position_(&self, group: &str, stream: &str) -> anyhow::Result<PositionAnswer> {
        // Limitation: the nodes this client was given, not the cluster's list (nor every node it
        // learned since: a removed one's address stays a link); given fewer, it reads `n - 1`
        // of those (a list of the nodes `__positions` is on, if that matters)
        let (n, start) = (self.given, self.preferred(stream));
        let nodes = (0..n).map(|i| (start + i) % n).collect();
        // (meets every two nodes a commit is acknowledged on: `Node::majority`)
        let need = n - n.min(2) + 1;
        let c = Control::Position {
            group: group.into(),
            stream: stream.into(),
        };
        let answers = (self.ask_quorum(nodes, (need, 1), &c, |r| match r {
            ControlResp::Cursor {
                cursor,
                order,
                generation,
            } => Some((cursor, order, generation)),
            _ => None,
        }))
        .await?;
        if answers.len() < need {
            let answered = answers.len();
            tracing::warn!(
                stream,
                group,
                answered,
                need,
                "a reopen read fewer nodes than meet every two copies of a commit: it may \
                 resume before its last acknowledged commit"
            );
        }
        let newest = newest_position(answers);
        // (the generation its next commits go under)
        (self
            .generations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner))
        .insert((group.into(), stream.into()), newest.2);
        Ok(newest)
    }

    /// `group`'s generation on `stream` by rule A: as this client last resumed or rewound it,
    /// or read from the nodes (`position_`) before its first commit.
    async fn generation(&self, group: &str, stream: &str) -> anyhow::Result<u64> {
        let key = (group.to_string(), stream.to_string());
        let known = |c: &Self| {
            (c.generations
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner))
            .get(&key)
            .copied()
        };
        if let Some(g) = known(self) {
            return Ok(g);
        }
        self.position_(group, stream).await?;
        Ok(known(self).unwrap_or(0))
    }

    /// Takes `group` back on `stream` to `cursor` on purpose (the start: an empty cursor):
    /// a commit of the group's next generation, which every node keeps over any commit of
    /// the one before (the Resume model's rule A), a late or retried one too; a plain commit
    /// never moves a group back. A reader still committing under the generation before (one
    /// that resumed before this) has its commits ignored, until it resumes again.
    pub async fn rewind(&self, group: &str, stream: &str, cursor: &Cursor) -> Result<()> {
        self.rewind_(group, stream, cursor).await.map_err(Error)
    }

    async fn rewind_(&self, group: &str, stream: &str, cursor: &Cursor) -> anyhow::Result<()> {
        let g = self.generation(group, stream).await? + 1;
        self.send_commit(group, stream, cursor, g).await?;
        (self
            .generations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner))
        .insert((group.into(), stream.into()), g);
        Ok(())
    }

    /// Stores `cursor` as `group`'s position on `stream`: a reader that reads ahead of what it
    /// has made durable (the archiver, until its upload is acknowledged) commits the cursor it
    /// kept for the durable part instead of its consumer's.
    pub async fn commit(&self, group: &str, stream: &str, cursor: &Cursor) -> Result<()> {
        self.commit_(group, stream, cursor).await.map_err(Error)
    }

    async fn commit_(&self, group: &str, stream: &str, cursor: &Cursor) -> anyhow::Result<()> {
        let g = self.generation(group, stream).await?;
        self.send_commit(group, stream, cursor, g).await
    }

    async fn send_commit(
        &self,
        group: &str,
        stream: &str,
        cursor: &Cursor,
        generation: u64,
    ) -> anyhow::Result<()> {
        let c = Control::Commit {
            group: group.into(),
            stream: stream.into(),
            cursor: cursor_to_wire(cursor, stream),
            generation,
        };
        match self.control(self.preferred(stream), &c).await?.1 {
            ControlResp::Committed => Ok(()),
            r => bail!("unexpected {r:?}"),
        }
    }

    /// Where `stream` ends: every acknowledged event is before this cursor. An acked batch is on
    /// `copies` (2) nodes, so one node's end can be short (a node just restarted, or repairing);
    /// the ends of any nodes - copies + 1 nodes, merged per writer log, include one of its copies
    /// (2 of 3 nodes, 3 of 4). A node that lost its disk can make the end short until repair:
    /// a reader starting there then reads a few acked events again (crates/models/src/mesh_b.rs, EndCoversAcked).
    pub async fn end(&self, stream: &str) -> Result<Cursor> {
        self.end_(stream).await.map_err(Error)
    }

    async fn end_(&self, stream: &str) -> anyhow::Result<Cursor> {
        // the stream's nodes are asked themselves: a node that does not hold the stream passes
        // the question on, and two such answers can be one node's end (the End model in crates/models/src/mesh_b.rs).
        // Nodes of a version that does not say where a stream is: an error, not a guess
        let its = self.mc.nodes_of(stream, self.preferred(stream)).await?;
        let its: Vec<usize> = its.into_iter().map(|n| n.0).collect();
        let n = its.len();
        let need = n - n.min(2) + 1; // the producers' copies: n.min(2)
        let q = Control::CursorAt {
            stream: stream.into(),
            time_ms: u64::MAX,
        };
        let (mut end, mut answered, mut last) = (Cursor::new(), 0, None);
        for node in its {
            match self.mc.control(node, &q).await {
                Ok(ControlResp::Cursor {
                    cursor: Some(w), ..
                }) => {
                    for (log, seq) in cursor_from_wire(w, stream) {
                        let e = end.entry(log).or_insert(0);
                        *e = (*e).max(seq);
                    }
                    answered += 1;
                    if answered == need {
                        return Ok(end);
                    }
                }
                Ok(r) => last = Some(anyhow::anyhow!("unexpected {r:?}")),
                Err(e) => last = Some(e),
            }
        }
        Err(last.unwrap_or_else(|| anyhow::anyhow!("no nodes")))
            .with_context(|| format!("the end of {stream} needs {need} nodes, {answered} answered"))
    }

    /// What a fold of a cursor of `stream` goes by (`Control::Ends`): the answer of each of the
    /// stream's nodes. An error if one does not answer, or is of a version before it.
    async fn ends(&self, stream: &str) -> anyhow::Result<Vec<Ends>> {
        let its = self.mc.nodes_of(stream, self.preferred(stream)).await?;
        let q = Control::Ends {
            stream: stream.into(),
        };
        let mut out = vec![];
        for (node, _) in its {
            let r = self.mc.control(node, &q).await?;
            let (ends, newest) = r
                .ends()
                .context("a node's answer to ends is of another kind")?;
            let log = |writer, epoch| LogId {
                stream: stream.into(),
                writer,
                epoch,
            };
            let ends = (ends.into_iter()).map(|(w, e, t, end)| (log(w, e), (t, end)));
            out.push((ends.collect(), newest.into_iter().collect()));
        }
        Ok(out)
    }

    /// The rounds of `ends` a `forget` of `cursor` goes by: `first`, then more, one after the
    /// other, while they still say something of it is gone, up to one more than nodes. None if
    /// a node does not answer one: then nothing is forgotten.
    async fn rounds(
        &self,
        stream: &str,
        cursor: &Cursor,
        first: &[Ends],
    ) -> Option<Vec<Vec<Ends>>> {
        let mut out = vec![first.to_vec()];
        let mut left = gone(cursor, first);
        while !left.is_empty() && out.len() <= first.len() {
            let r = self.ends(stream).await.ok()?;
            let g = gone(cursor, &r);
            left.retain(|l| g.contains(l));
            out.push(r);
        }
        Some(out)
    }

    /// Deletes the stream: every writer log of it there is, on every node, for good. Returns
    /// the epoch it is deleted below (0: there was nothing of it to delete). A producer created
    /// after this (its epoch is the clock, above any before it) writes a new stream of the
    /// name; one created before is refused.
    ///
    /// Sent to one node at most: a delete applied again would also delete a writer that
    /// started in between. When the node it was sent to does not answer, the
    /// stream's floor is asked of another: risen since before the delete was sent, the delete
    /// took effect (or another one did) and that is the answer. Otherwise the outcome is
    /// unknown: the node may still apply it, and `deleted_below` tells when it has.
    pub async fn delete(&self, stream: &str) -> Result<u64> {
        let c = Control::Delete {
            stream: stream.into(),
        };
        self.delete_with(stream, c).await.map_err(Error)
    }

    /// `delete` by the stream's owner of `epoch` (`Control::DeleteOwned`): refused, deleting
    /// nothing, if a node of the stream promised a newer owner (the error says `fenced`).
    pub async fn delete_owned(&self, stream: &str, epoch: u64) -> Result<u64> {
        let c = Control::DeleteOwned {
            stream: stream.into(),
            epoch,
        };
        self.delete_with(stream, c).await.map_err(Error)
    }

    /// `delete`'s request `c`, sent to one node and no more.
    async fn delete_with(&self, stream: &str, c: Control) -> anyhow::Result<u64> {
        let node = self.preferred(stream);
        // (asked of the next node: the delete's own may be the one that fails it)
        let before = self.floor_at(node + 1, stream).await.ok();
        let body = Bytes::from(serde_json::to_vec(&c)?);
        let f = match self.mc.once(node, Kind::Control, body).await {
            Ok((_, f)) => f,
            Err(e) => {
                if let Some(before) = before
                    && let Ok(now) = self.floor_at(node + 1, stream).await
                    && now > before
                {
                    return Ok(now);
                }
                return Err(e.context(format!(
                    "the stream was deleted below {before:?} before: once deleted_below is above that, the delete took effect"
                )));
            }
        };
        let f = crate::rpc::RpcClient::answer(f)?;
        anyhow::ensure!(f.kind == Kind::ControlResp, "unexpected {:?}", f.kind);
        let r: ControlResp = serde_json::from_slice(&f.body)?;
        r.deleted().with_context(|| format!("unexpected {r:?}"))
    }

    /// The epoch `stream` is deleted below, as its nodes have it (0: never deleted): above
    /// what it was before a delete whose outcome was unknown, that delete took effect.
    pub async fn deleted_below(&self, stream: &str) -> Result<u64> {
        self.floor_at(self.preferred(stream), stream)
            .await
            .map_err(Error)
    }

    /// `deleted_below`, asked of node `start` first.
    async fn floor_at(&self, start: usize, stream: &str) -> anyhow::Result<u64> {
        let c = Control::Floor {
            stream: stream.into(),
        };
        let (_, r) = self.control(start, &c).await?;
        r.deleted().with_context(|| format!("unexpected {r:?}"))
    }

    /// Takes the stream over as its owner (Enterprise; `owned`), at the clock's epoch in
    /// nanoseconds: above every owner before it, as a producer's epoch is.
    pub async fn own(&self, stream: &str) -> Result<owned::Owner> {
        let epoch = crate::clock::epoch_nanos();
        owned::Owner::takeover_(self.mc.clone(), stream, epoch)
            .await
            .map_err(Error)
    }

    /// Forks owned stream `from` at `at` to a new owned stream `to` (`owned::fork`), taking
    /// `to` over at the clock's epoch if it copies: its owner, whose events go on at `at + 1`.
    /// None: `to` already is this fork whole (a retry after it finished), and its owner, if
    /// any, keeps it; take it over (`own`) to write.
    #[cfg(feature = "agents")]
    pub async fn fork(&self, from: &str, at: u64, to: &str) -> Result<Option<owned::Owner>> {
        let epoch = crate::clock::epoch_nanos();
        owned::fork(self, from, at, to, epoch, |_, _| async { Ok(()) }).await
    }

    /// The names of the streams with `prefix` that hold something, in order. Not a snapshot:
    /// a stream created or deleted meanwhile may or may not be named.
    pub async fn streams(&self, prefix: &str) -> Result<Vec<String>> {
        self.mc.streams(prefix, 0).await.map_err(Error)
    }

    /// What the streams with `prefix` hold on each node (`MeshClient::stored`): the usage
    /// meter's sample.
    pub async fn stored(&self, prefix: &str) -> Vec<Option<(u64, u64)>> {
        self.mc.stored(prefix).await
    }

    /// One page of `streams`: at most `limit` names after `after`, and whether there are
    /// more (ask again with the last name as `after`).
    pub async fn streams_page(
        &self,
        prefix: &str,
        after: &str,
        limit: u32,
    ) -> Result<(Vec<String>, bool)> {
        self.streams_page_(prefix, after, limit)
            .await
            .map_err(Error)
    }

    async fn streams_page_(
        &self,
        prefix: &str,
        after: &str,
        limit: u32,
    ) -> anyhow::Result<(Vec<String>, bool)> {
        let q = Control::Streams {
            prefix: prefix.into(),
            after: after.into(),
            limit,
            local: false,
        };
        match self.control(0, &q).await?.1 {
            ControlResp::Streams { names, more } => Ok((names, more)),
            r => bail!("unexpected {r:?}"),
        }
    }

    /// A live feed of `stream` from `cursor` (`MeshClient::tail`), through the first node
    /// that takes it: the stored batches as they come, for a reader that waits for the
    /// stream's next event and then polls a `Consumer`.
    ///
    /// A feed's position (`Tail::cursor`) names a log per writer start it has seen, as a
    /// consumer's does: a cursor of `FOLD_AT` logs or more is folded first (`fold`, by what
    /// the stream's nodes say), so a feed opened again from where one ended goes on past any
    /// number of starts. A fold the nodes cannot answer leaves the cursor as it is.
    /// (feature `wire`: icecore-wire's feed, and its errors)
    #[cfg(feature = "wire")]
    pub async fn tail(&self, stream: &str, cursor: &Cursor) -> anyhow::Result<crate::mesh::Tail> {
        let mut cursor = std::borrow::Cow::Borrowed(cursor);
        if cursor.len() >= FOLD_AT
            && let Ok(answers) = self.ends(stream).await
        {
            fold(cursor.to_mut(), stream, &answers);
            let rounds = self.rounds(stream, &cursor, &answers).await;
            forget(cursor.to_mut(), &rounds.unwrap_or_default());
        }
        let n = self.mc.node_count();
        let first = self.preferred(stream);
        let mut last = None;
        for i in 0..n {
            let wire = cursor_to_wire(&cursor, stream);
            match self.mc.tail((first + i) % n, stream, wire).await {
                Ok(t) => return Ok(t),
                Err(e) => last = Some(e),
            }
        }
        Err(last.expect("at least one node")).context("no node took the feed")
    }

    /// A live feed of a set of streams (`MeshClient::subscribe_many`), through the first
    /// node that takes it from the first stream's preferred one: one feed for any number of
    /// streams, where `tail`s are one feed each. The node carries the members it does not
    /// hold. When it ends, open it again with `Many::members`. A feed is live and has no
    /// position: one opened again starts from its new node's now, so it can miss what was
    /// written while none was open, and can give again a batch the last one gave, one that
    /// landed on its new node after it opened (repair bringing a copy there late). Tell such a
    /// batch by its `BatchId`; read with a consumer for every event once. (feature `wire`:
    /// icecore-wire's feed, and its errors)
    #[cfg(any(test, feature = "wire"))]
    pub async fn subscribe_many(&self, streams: &[String]) -> anyhow::Result<crate::mesh::Many> {
        let n = self.mc.node_count();
        let first = streams.first().map_or(0, |s| self.preferred(s));
        let mut last = None;
        for i in 0..n {
            match self.mc.subscribe_many((first + i) % n, streams).await {
                Ok(m) => return Ok(m),
                Err(e) => last = Some(e),
            }
        }
        Err(last.expect("at least one node")).context("no node took the feed")
    }

    #[cfg(feature = "agents")]
    /// One event of an extents stream, rebuilt by a node: for a reader that does not hold
    /// the stream's arena (a debugger opening one request). `seq` is the event's sequence
    /// number as a consumer yields it. `None`: retention took the event, or the start of the
    /// arena it is stored against. An event over about 16 MiB, or one whose arena is over
    /// `extents::REBUILD_BYTES` stored or rebuilt, is refused: read it with a consumer.
    pub async fn event(
        &self,
        stream: &str,
        writer: &str,
        epoch: u64,
        seq: u64,
    ) -> Result<Option<Bytes>> {
        self.event_(stream, writer, epoch, seq).await.map_err(Error)
    }

    #[cfg(feature = "agents")]
    async fn event_(
        &self,
        stream: &str,
        writer: &str,
        epoch: u64,
        seq: u64,
    ) -> anyhow::Result<Option<Bytes>> {
        let log = LogId {
            stream: stream.into(),
            writer: writer.into(),
            epoch,
        };
        let body = Bytes::from(serde_json::to_vec(&Control::ReadEvent { log, seq })?);
        let (n, start) = (self.mc.node_count(), self.preferred(stream));
        let mut last = anyhow::anyhow!("no node holds all of the event");
        // a node that does not hold all of it may be behind (an acked batch is on 2 of 3)
        for i in 0..n {
            match self
                .mc
                .call((start + i) % n, Kind::Control, body.clone())
                .await
            {
                Ok(f) if f.kind == Kind::Batches => return Ok(Some(f.body)),
                // gone for good; or this node does not hold all of it, and the next may
                Ok(f) => {
                    if let Ok(ControlResp::Event { gone: true }) = serde_json::from_slice(&f.body) {
                        return Ok(None);
                    }
                }
                Err(e) => last = e,
            }
        }
        Err(last).with_context(|| format!("{stream}/{writer} seq {seq}"))
    }

    /// A compacted stream's newest value of every key, by key: merged from as many of the
    /// stream's nodes as meet every two that acknowledged a put (a consumer's `need`), each
    /// key's newest by the order its node answers with it (crates/models/src/latest.rs, rules
    /// `quorum` and `ordered`). One node's answer missed a put the other two acknowledged.
    pub async fn latest(&self, stream: &str) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.latest_(stream).await.map_err(Error)
    }

    async fn latest_(&self, stream: &str) -> anyhow::Result<Vec<(Vec<u8>, Bytes)>> {
        let (entries, ..) = self.latest_ordered_(stream).await?;
        Ok(entries
            .into_iter()
            .map(|(k, v)| (k, Bytes::from(v)))
            .collect())
    }

    /// `latest`, with each value's order (`ControlResp::Latest`'s): what a door that is one
    /// node to its clients answers them (the gateway's frames door).
    pub async fn latest_ordered(&self, stream: &str) -> Result<LatestAnswer> {
        self.latest_ordered_(stream).await.map_err(Error)
    }

    async fn latest_ordered_(&self, stream: &str) -> anyhow::Result<LatestAnswer> {
        let start = self.preferred(stream);
        let nodes = readers(
            self.mc.nodes_of(stream, start).await,
            self.mc.node_count(),
            start,
        );
        let n = nodes.len();
        let need = n - n.min(2) + 1; // the producers' copies: n.min(2)
        let c = Control::Latest {
            stream: stream.into(),
        };
        let answers = (self.ask_quorum(nodes, (need, need), &c, |r| match r {
            ControlResp::Latest {
                entries,
                order,
                floor,
            } => Some((entries, order, floor)),
            _ => None,
        }))
        .await?;
        Ok(merge_latest(answers.into_iter().map(|(_, a)| a).collect()))
    }

    /// `c` to the first `need` of `nodes` at once, and to the next for each that fails or
    /// answers what `take` does not take: the answers `take` took, each with its node's place
    /// in `nodes`, once `need` have, or once every node was asked, if `least` have.
    async fn ask_quorum<T>(
        &self,
        nodes: Vec<usize>,
        (need, least): (usize, usize),
        c: &Control,
        take: impl Fn(ControlResp) -> Option<T>,
    ) -> anyhow::Result<Vec<(usize, T)>> {
        let (mut answers, mut last) = (vec![], None);
        let mut asking = tokio::task::JoinSet::new();
        let mut next = nodes.into_iter().enumerate();
        let ask = |asking: &mut tokio::task::JoinSet<_>, (at, node)| {
            let (mc, c) = (self.mc.clone(), c.clone());
            asking.spawn(async move { (at, mc.control(node, &c).await) });
        };
        for x in next.by_ref().take(need) {
            ask(&mut asking, x);
        }
        while let Some(r) = asking.join_next().await {
            match r.context("an ask")? {
                (at, Ok(r)) => match take(r) {
                    Some(t) => answers.push((at, t)),
                    None => last = Some(anyhow::anyhow!("an unexpected answer to {c:?}")),
                },
                (_, Err(e)) => last = Some(e),
            }
            if answers.len() == need {
                return Ok(answers);
            }
            if answers.len() + asking.len() < need
                && let Some(x) = next.next()
            {
                ask(&mut asking, x);
            }
        }
        if answers.len() >= least {
            return Ok(answers);
        }
        let e = last.unwrap_or_else(|| anyhow::anyhow!("no node"));
        Err(e).with_context(|| format!("{} of the {need} nodes needed answered", answers.len()))
    }
}

#[cfg(test)]
impl Producer {
    /// A batch in flight of this epoch whose append is `task`.
    fn fly(
        &mut self,
        ids: Vec<u64>,
        bytes: &'static [u8],
        retried: bool,
        task: tokio::task::JoinHandle<anyhow::Result<()>>,
    ) {
        let bytes = Bytes::from_static(bytes);
        self.flying.extend(&ids);
        self.flying_bytes += bytes.len();
        let epoch = self.log.epoch;
        self.in_flight.push_back(Flight {
            ids,
            size: bytes.len(),
            bytes,
            epoch,
            retried,
            task: Some(task),
            sealed: None,
        });
    }

    /// `fly`, its outcome `r`.
    fn fly_as(
        &mut self,
        ids: Vec<u64>,
        bytes: &'static [u8],
        retried: bool,
        r: anyhow::Result<()>,
    ) {
        self.fly(ids, bytes, retried, tokio::spawn(async move { r }));
    }
}

#[cfg(test)]
fn refused_with(status: proto::AckStatus) -> anyhow::Result<()> {
    Err(mesh::Refused(proto::Ack {
        status,
        copies: 0,
        nodes: 0,
        crc: 0,
    })
    .into())
}

/// A batch in flight: its dedup ids, its bytes and epoch, whether an attempt of it had its
/// outcome unknown at its deadline (it is sent again), and its append.
struct Flight {
    ids: Vec<u64>,
    bytes: Bytes,
    epoch: u64,
    retried: bool,
    /// None: a rider, a flush that joined the batch held, with no bytes and acked at once,
    /// told past that batch's first (`Producer::hold`).
    task: Option<tokio::task::JoinHandle<anyhow::Result<()>>>,
    /// What it adds to `flying_bytes`; `sealed`: the first of a batch held (`Gate`), its bytes
    /// there once sent.
    size: usize,
    sealed: Option<Arc<std::sync::OnceLock<Bytes>>>,
}

/// A producer's appends unanswered (`COALESCE_AT`), shared with their tasks, and the batch
/// `flush` fills meanwhile, sent once fewer are (`Producer::hold`).
#[derive(Default)]
struct Gate {
    busy: usize,
    held: Option<Held>,
    /// Tests: the node's answer to an attempt of a batch (none: the stream's nodes).
    #[cfg(test)]
    answer: Option<Answer>,
}

#[cfg(test)]
type Answer = Arc<
    dyn Fn(Bytes) -> std::pin::Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>>
        + Send
        + Sync,
>;

/// A batch not sent yet: events of contiguous sequences from `first`, their bytes as `push`
/// counts them. `go` takes its bytes once encoded, and `sealed` keeps them: never changed
/// after, every attempt sends them.
struct Held {
    log: LogId,
    first: u64,
    events: Vec<(u64, Vec<u8>, Vec<u8>)>,
    bytes: usize,
    codec: Option<BatchCodec>,
    go: tokio::sync::oneshot::Sender<(Bytes, Option<mesh::Started>)>,
    sealed: Arc<std::sync::OnceLock<Bytes>>,
    /// Where `launch` queues it, on its node's open connection, in its place among the batches
    /// sent straight (`MeshClient::try_start_append`): the client, the nodes in turn, the copies.
    start: Option<(Arc<MeshClient>, Arc<[usize]>, u8)>,
}

impl Gate {
    /// Sends the batch held, if one is: its events encoded once, its attempt counted.
    // Limitation: encoded under the gate's lock (up to 1 MiB, about a millisecond); encode
    // outside it if a flush is seen waiting on it
    fn launch(&mut self) {
        let Some(h) = self.held.take() else { return };
        let evs: Vec<(u64, &[u8], &[u8])> = (h.events.iter())
            .map(|(t, k, p)| (*t, &k[..], &p[..]))
            .collect();
        // (an error is not reached: `hold` kept it within the batch limits; its task, given
        // nothing, panics: its outcome unknown)
        let b = match h.codec {
            Some(c) => Batch::encode_with(c, &h.log, h.first, &evs),
            None => Batch::encode_keyed(&h.log, h.first, &evs),
        };
        if let Ok(b) = b
            && !h.go.is_closed()
        {
            let _ = h.sealed.set(b.clone());
            let start = h.start.as_ref();
            // (a test's answers stand in for the nodes: nothing is sent)
            #[cfg(test)]
            let start = start.filter(|_| self.answer.is_none());
            let first = start.and_then(|(mc, to, n)| mc.try_start_append(to, &b, *n));
            if h.go.send((b, first)).is_ok() {
                self.busy += 1;
            }
        }
    }
}

impl Drop for Flight {
    fn drop(&mut self) {
        if let Some(t) = &self.task {
            t.abort(); // (a producer dropped leaves no append running for it)
        }
    }
}

/// Events of one writer log, appended in batches. A writer log is dense from sequence 0 within
/// an epoch: a cursor reads it only as far as it goes on without a gap, and stops at a gap until
/// it fills. A producer never leaves one behind an ack: a batch whose outcome is unknown
/// is sent again as it was, in its place, and after one refused the producer goes on in a new
/// epoch of its writer from 0, telling the younger batches of the old one refused.
pub struct Producer {
    client: Client,
    log: LogId,
    next_seq: u64,
    events: Vec<(u64, Vec<u8>, Vec<u8>)>,
    bytes: usize,
    copies: u8,
    /// The node it sends to (`home`), once asked for, and the nodes it tries in turn
    /// (`tries`); `moved`: ask again.
    home: Option<(usize, u32)>,
    tries: Arc<[usize]>,
    moved: Arc<std::sync::atomic::AtomicBool>,
    /// Each batch in flight answers with the dedup ids it carried: `flying`, the ids of all of
    /// them, and `dedups`, whether this producer has sent any (`send` with an id).
    in_flight: std::collections::VecDeque<Flight>,
    flying: std::collections::HashSet<u64>,
    /// The bytes of the batches in flight (`MAX_IN_FLIGHT_BYTES`).
    flying_bytes: usize,
    /// The epoch before this one ended at a batch whose outcome is unknown, not at a refused
    /// one: its younger batches are told the same (the Pipeline model's `unsure`).
    unsure: bool,
    dedups: bool,
    compress: Option<BatchCodec>,
    chunked: bool,
    /// An extents producer: the log's encoder, an event it refused (reported by the next
    /// `flush`), and the append that failed (the producer sends nothing after it).
    #[cfg(feature = "agents")]
    extents: Option<extents::Encoder>,
    refused: Option<anyhow::Error>,
    failed: Option<String>,
    /// An appendable message is open (`begin`).
    open: bool,
    gate: Arc<std::sync::Mutex<Gate>>,
    /// The riders in flight, which `MAX_IN_FLIGHT` does not count: the batches do (`hold`).
    riders: usize,
}

impl Producer {
    /// The producer's writer log, and the sequence its next event's first stored event
    /// takes: what names an event to `Client::event`.
    pub fn position(&self) -> (&LogId, u64) {
        (&self.log, self.next_seq + self.events.len() as u64)
    }

    /// Payloads go as one compressed block per batch (on by default, zstd: `set_batch_codec`).
    /// The broker stores and replicates the block as sent and deduplicates without
    /// decompressing it; it decompresses it once on the way in, to refuse a block that does
    /// not decompress, and on reads that look into events. Off, payloads go as they are.
    pub fn set_compression(&mut self, on: bool) {
        self.compress = on.then_some(BatchCodec::Zstd);
    }

    /// Compresses each batch's block with `codec`, zstd by default: it stores traces
    /// and market data in about 1.5 times fewer bytes than `Lz4`, which takes about half its
    /// client CPU and a third of its decode CPU (`results/codecs.md`): the fallback where the
    /// client's CPU is scarcer than bytes. Readers and nodes read both.
    pub fn set_batch_codec(&mut self, codec: BatchCodec) {
        self.compress = Some(codec);
    }

    /// Sends events of any size up to `MAX_EVENT_BYTES`: each event carries a one-byte tag,
    /// and one larger than `CHUNK_BYTES` goes as several events of the stream, which a
    /// consumer that is `set_chunked` too puts back together (one that is not sees the tagged
    /// chunks as events). Every producer and consumer of the stream must agree; set it before
    /// the first `send`. Not for compacted streams: a `put` is tagged and never cut.
    pub fn set_chunked(&mut self, on: bool) {
        self.chunked = on;
    }

    /// Stores each event as what it adds to what this producer's writer log already holds (an
    /// agent's request that repeats the conversation costs what is new in it): see
    /// [`extents`]. Every producer and consumer of the stream must agree; set it before the
    /// first `send`. It includes `set_chunked`. What it changes for the caller:
    ///
    /// - **No dedup ids and no `put`**: an event the broker drops or compacts away takes with
    ///   it bytes that later events name. Both are refused: the next `flush` reports it.
    /// - **After an append failed** (`flush` or `sync` returned its error) the producer sends
    ///   nothing more: what it encoded since names bytes the stream may not hold, and the
    ///   broker serves nothing of a writer log past a missing batch. Events sent since the
    ///   last `sync` that returned `Ok` are unknown, as without this mode; a new producer
    ///   (a new writer log, a new arena) sends them again.
    /// - **Memory**: the producer holds its arena, up to `Extents::arena_bytes` and one
    ///   event's new bytes, about 0.4 times that for its index, and its last event
    ///   (`extent_bytes`). `park` lets go of it.
    /// - **Retention**: a trim that cuts this writer log inside an arena leaves the rest of
    ///   that arena's events unreadable (readers pass over them): up to
    ///   `Extents::reset_events - 1` events past the trim.
    #[cfg(feature = "agents")]
    pub fn set_extents(&mut self, on: Option<extents::Extents>) {
        self.extents = on.map(extents::Encoder::new);
        self.chunked |= self.extents.is_some();
    }

    /// The bytes an extents producer holds for its writer log (0: none).
    #[cfg(feature = "agents")]
    pub fn extent_bytes(&self) -> usize {
        self.extents.as_ref().map_or(0, |e| e.bytes())
    }

    /// An extents producer lets go of its arena: its next event starts a new one. For a
    /// stream that has gone idle (a producer does not notice by itself).
    #[cfg(feature = "agents")]
    pub fn park(&mut self) {
        if let Some(e) = self.extents.as_mut() {
            e.park();
        }
    }

    /// An extents producer (`set_extents`): none without `agents`.
    fn extents_on(&self) -> bool {
        #[cfg(feature = "agents")]
        return self.extents.is_some();
        #[cfg(not(feature = "agents"))]
        false
    }

    /// An event this producer cannot send in its mode: the next `flush` says so.
    fn refuse(&mut self, why: &str) {
        let log = &self.log;
        let e = anyhow::anyhow!(
            "{}/{}: {why}; the event was not sent",
            log.stream,
            log.writer
        );
        self.refused = self.refused.take().or(Some(e));
    }

    /// Buffers an event with its dedup id (a Redpanda dedup fork's `redpanda-dedup-key`; empty: never
    /// deduplicated), sent as `dedup_key` says. `flush` sends it; flush when `is_full`.
    pub fn send(&mut self, time_us: u64, dedup_id: &[u8], payload: &[u8]) {
        if self.open {
            return self.refuse("a message is open: commit or abort it first");
        }
        let key = dedup_key(dedup_id);
        self.dedups |= !key.is_empty();
        #[cfg(feature = "agents")]
        if self.extents.is_some() {
            if self.failed.is_some() {
                return; // the next `flush` says so
            }
            if !key.is_empty() {
                return self.refuse("an extents stream takes no dedup ids");
            }
            // (the event's first chunk gets the next sequence number)
            let seq = self.next_seq + self.events.len() as u64;
            match self.extents.as_mut().unwrap().encode(seq, payload) {
                Ok(stored) => {
                    (chunks(&stored, CHUNK_BYTES)).for_each(|c| self.push(time_us, &[], c))
                }
                Err(e) => self.refuse(&e.to_string()),
            }
            return;
        }
        if !self.chunked {
            return self.push(time_us, &key, payload.to_vec());
        }
        // the id is its first chunk's: the others have none, so the broker's dedup does not
        // take them for copies of the first (a duplicate event loses its first chunk, and a
        // consumer passes over the rest)
        for (i, chunk) in chunks(payload, CHUNK_BYTES).enumerate() {
            self.push(time_us, if i == 0 { &key } else { &[] }, chunk);
        }
    }

    /// Buffers an event of a compacted stream: `key` is its compaction key, kept as is.
    pub fn put(&mut self, time_us: u64, key: &[u8], payload: &[u8]) {
        if self.open {
            return self.refuse("a message is open: commit or abort it first");
        }
        if self.extents_on() {
            return self.refuse("an extents stream is not compacted");
        }
        match self.chunked {
            true => self.push(time_us, key, [&[WHOLE][..], payload].concat()),
            false => self.push(time_us, key, payload.to_vec()),
        }
    }

    /// Begins an appendable message with its first part (an LLM's first tokens): one event
    /// whose end is not known yet, sent as it is written. `append` adds to it, `commit` ends
    /// it, `abort` drops it; nothing else is sent while it is open. A consumer that is
    /// `set_chunked` gets it whole at its commit, one that is `set_deltas` each part as it
    /// arrives (`chunks`, appendable messages). A chunked producer only, without extents; no
    /// dedup id. Each part is buffered as any event: `flush` sends it.
    #[cfg(feature = "agents")]
    pub fn begin(&mut self, time_us: u64, part: &[u8]) {
        self.part(time_us, true, false, part)
    }

    /// Adds a part to the open message.
    #[cfg(feature = "agents")]
    pub fn append(&mut self, time_us: u64, part: &[u8]) {
        self.part(time_us, false, false, part)
    }

    /// Ends the open message with its last part (may be empty): readers get it whole.
    #[cfg(feature = "agents")]
    pub fn commit(&mut self, time_us: u64, part: &[u8]) {
        self.part(time_us, false, true, part)
    }

    /// Ends the open message without a commit: readers of whole events never see it, and
    /// readers of deltas are told.
    #[cfg(feature = "agents")]
    pub fn abort(&mut self, time_us: u64) {
        match self.open {
            true => self.push(time_us, &[], vec![ABORT]),
            false => self.refuse("no message is open"),
        }
        self.open = false;
    }

    /// A part of an appendable message, as `chunks::tagged`: `opens` begins it, `closes`
    /// commits it.
    #[cfg(feature = "agents")]
    fn part(&mut self, time_us: u64, opens: bool, closes: bool, part: &[u8]) {
        if !self.chunked || self.extents_on() {
            return self.refuse("an appendable message takes a chunked producer, not extents");
        }
        if self.open == opens {
            return self.refuse(match opens {
                true => "a message is open: commit or abort it first",
                false => "no message is open",
            });
        }
        self.open = !closes;
        tagged(part, CHUNK_BYTES, opens, closes).for_each(|c| self.push(time_us, &[], c));
    }

    fn push(&mut self, time_us: u64, key: &[u8], payload: Vec<u8>) {
        self.bytes += 14 + key.len() + payload.len();
        self.events.push((time_us, key.to_vec(), payload));
    }

    /// Batches sent and not yet acknowledged: one a `flush` (one a batch of a chunked
    /// producer's), those that joined the batch held while `COALESCE_AT` appends were
    /// unanswered included.
    pub fn in_flight(&self) -> usize {
        self.in_flight.len()
    }

    /// Waits until every batch sent so far is acknowledged (durable on `copies` nodes). An
    /// error that is `Error::append_refused` stored none of its batch, which is not sent
    /// again: send its events again, or they are lost. One that is `Error::outcome_unknown`
    /// may be stored, and is not sent again either; one that is `Error::still_in_flight` is
    /// sent again in its place.
    pub async fn sync(&mut self) -> Result<()> {
        self.sync_().await.map_err(Error)
    }

    async fn sync_(&mut self) -> anyhow::Result<()> {
        self.flush_().await?;
        while !self.in_flight.is_empty() {
            self.take_oldest().await?;
        }
        Ok(())
    }

    /// Waits for the oldest batch's outcome. Its dedup ids are in flight no longer, whatever
    /// became of it. An extents producer whose append failed sends nothing more. Another's
    /// batch whose outcome is unknown at its deadline is sent again in its place, the oldest
    /// still (`StillInFlight`): no ack after it is told before it settles. A refused one leaves
    /// its log a gap no batch fills: the producer goes on in a new epoch of its writer
    /// from sequence 0, and the younger batches of the old one, stored or not past it and never
    /// read, are told refused. A refusal after an attempt of the batch whose outcome was unknown
    /// is no refusal (that attempt may be stored): `OutcomeUnknown`, for the younger too (the
    /// Pipeline model in crates/models/src/client.rs, `oldest_first`, `fails_younger`,
    /// `unsure`).
    async fn take_oldest(&mut self) -> anyhow::Result<()> {
        let extents = self.extents_on();
        let f = self.in_flight.front_mut().expect("a batch in flight");
        let r = match &mut f.task {
            None => Ok(()), // (a rider: past its batch's first, refused or not by its epoch)
            Some(task) => match task.await {
                Ok(r) => r,
                // (a task that panicked: what it did is not known)
                Err(e) => Err(anyhow::Error::new(e).context("an append's task failed")),
            },
        };
        if let Some(sealed) = f.sealed.take() {
            f.bytes = sealed.get().cloned().unwrap_or_default(); // (sent: its outcome came)
        }
        let (dead, b) = (f.epoch != self.log.epoch, f.bytes.clone());
        // (what settles a batch: a refusal; a node of an older protocol, which was sent nothing
        // and says so to every attempt; a task that panicked; nothing else does, and it is sent
        // again in its place)
        let nothing = |e: &anyhow::Error| {
            e.downcast_ref::<mesh::Refused>().is_some() || e.root_cause().is::<proto::OldProtocol>()
        };
        let settles = |e: &anyhow::Error| nothing(e) || e.is::<tokio::task::JoinError>();
        if let Err(e) = &r
            && !settles(e)
            && !dead
            && !extents
        {
            // (in its place first an append that says it is to be sent again: a wait dropped
            // while the next is spawned takes this one again, never the finished one)
            let again = || Err(anyhow::anyhow!("not sent again yet"));
            (f.task, f.retried) = (Some(tokio::spawn(async move { again() })), true);
            let task = self.spawn_append(b).await;
            self.in_flight.front_mut().expect("a batch in flight").task = Some(task);
            return Err(r.unwrap_err().context(StillInFlight));
        }
        let f = self.in_flight.pop_front().expect("a batch in flight");
        for id in &f.ids {
            self.flying.remove(id);
        }
        self.flying_bytes -= f.size;
        self.riders -= usize::from(f.task.is_none());
        if dead {
            return Err(match self.unsure {
                true => OutcomeUnknown("past a batch of its epoch whose outcome is unknown".into())
                    .into(),
                false => anyhow::Error::new(mesh::Refused(proto::Ack {
                    status: proto::AckStatus::Rejected,
                    copies: 0,
                    nodes: 0,
                    crc: 0,
                }))
                .context("past a refused batch of its epoch"),
            });
        }
        let Err(e) = r else { return Ok(()) };
        if self.extents_on() {
            self.failed = Some(format!("{e:#}"));
            self.events.clear();
            self.bytes = 0;
        }
        // (nothing of it stored, unless an attempt before was of an outcome unknown; a panicked
        // task's may be: its outcome unknown for good, and past it the epoch may hold a gap. An
        // extents producer's new epoch is never used: it sends nothing more)
        self.unsure = !nothing(&e) || f.retried;
        self.log.epoch = crate::clock::epoch_nanos().max(self.log.epoch + 1);
        self.next_seq = 0;
        match self.unsure {
            true => Err(OutcomeUnknown(format!("{e:#}")).into()),
            false => Err(e),
        }
    }

    pub fn is_full(&self) -> bool {
        self.events.len() >= MAX_BATCH_EVENTS || self.bytes >= MAX_BATCH_BYTES
    }

    /// Sends the buffered events as one batch, keeping up to `MAX_IN_FLIGHT` batches of up to
    /// `MAX_IN_FLIGHT_BYTES` waiting for their acks (it waits for an ack beyond that); `sync`
    /// waits for all of them. A failed append is retried with the same bytes, which is
    /// idempotent, but for one a node refused (`Error::append_refused`): nothing of it is stored or sent again.
    ///
    /// A chunked producer sends what is buffered as batches of about `MAX_BATCH_BYTES` (one
    /// event's chunks fill several), in order; the others send it as one batch, as before.
    pub async fn flush(&mut self) -> Result<()> {
        self.flush_().await.map_err(Error)
    }

    async fn flush_(&mut self) -> anyhow::Result<()> {
        if let Some(e) = self.refused.take() {
            return Err(e);
        }
        if let Some(e) = &self.failed {
            let log = &self.log;
            bail!(
                "{}/{}: an append failed ({e}); this producer sends nothing more",
                log.stream,
                log.writer
            );
        }
        while !self.events.is_empty() {
            let mut n = self.events.len();
            if self.chunked {
                let mut bytes = 0;
                let sizes = self.events.iter().map(|e| 14 + e.1.len() + e.2.len());
                let fits = sizes.take_while(|size| {
                    bytes += size;
                    bytes <= MAX_BATCH_BYTES
                });
                n = fits.count().max(1);
            }
            // A node drops the copy of an id that reaches it second, and batches in flight
            // reach it in any order: a batch that repeats an id of one in flight (the
            // application's retry of an event) waits for it, so the first one sent is the one
            // kept and the events stay in the order they were sent.
            let ids: Vec<u64> = match self.dedups {
                true => (self.events[..n].iter())
                    .filter(|e| !e.1.is_empty())
                    .map(|e| proto::id_digest(&e.1))
                    .collect(),
                false => vec![],
            };
            let most = match ids.iter().any(|id| self.flying.contains(id)) {
                true => 1,
                false => MAX_IN_FLIGHT,
            };
            // (room for it first; an id in flight empties the window, so none is unanswered
            // and nothing is held)
            let raw: usize = self.events[..n]
                .iter()
                .map(|e| 14 + e.1.len() + e.2.len())
                .sum();
            while self.in_flight.len() - self.riders >= most
                || (!self.in_flight.is_empty() && self.flying_bytes + raw > MAX_IN_FLIGHT_BYTES)
            {
                self.take_oldest().await?;
            }
            if self.hold(&ids, n, raw) {
                continue;
            }
            let evs: Vec<(u64, &[u8], &[u8])> = (self.events[..n].iter())
                .map(|(t, k, p)| (*t, &k[..], &p[..]))
                .collect();
            let b = match self.compress {
                Some(c) => Batch::encode_with(c, &self.log, self.next_seq, &evs)?,
                None => Batch::encode_keyed(&self.log, self.next_seq, &evs)?,
            };
            // (a batch alone goes whatever its size; encoded before the wait, which changes
            // nothing it holds: an outcome that moves the epoch or the sequence errs out here)
            while self.in_flight.len() - self.riders >= most
                || (!self.in_flight.is_empty() && self.flying_bytes + b.len() > MAX_IN_FLIGHT_BYTES)
            {
                self.take_oldest().await?;
            }
            self.put_batch(ids, b).await;
            self.next_seq += n as u64;
            self.events.drain(..n);
        }
        self.bytes = 0;
        Ok(())
    }

    /// Puts the first `n` buffered events, `raw` bytes as `push` counts them, carrying dedup
    /// ids `ids`, in the batch held while `COALESCE_AT` appends are unanswered, and whether it
    /// did: they join it while their sequences follow its own, their codec is its own and it
    /// stays within the batch limits; otherwise they start a new one, and the one held before,
    /// full, of an older epoch or of another codec, goes now. Joined or not, a batch sent is never changed, so a retry is its very
    /// bytes. Each flush keeps its own place in flight, told oldest first: the first of a
    /// batch held waits for its outcome, and each that joined it (a rider) is told only past
    /// that one: acked with it, or past its refusal as the younger of its epoch are
    /// (`take_oldest`).
    fn hold(&mut self, ids: &[u64], n: usize, raw: usize) -> bool {
        let Some(to) = self.home else { return false };
        let mut g = self.gate.lock().expect("the gate");
        if g.busy < COALESCE_AT {
            return false; // (none is held below COALESCE_AT: the answer that drops below sends it)
        }
        // (one the encoder may refuse goes as a batch alone, after the one held: its error its
        // own, and the batch held within the limits, its launch never refused)
        let events = &self.events[..n];
        if n > MAX_BATCH_EVENTS
            || raw > MAX_BATCH_BYTES
            || events.iter().any(|e| e.1.len() > proto::MAX_KEY)
        {
            g.launch();
            return false;
        }
        let mut f = Flight {
            ids: ids.to_vec(),
            bytes: Bytes::new(),
            epoch: self.log.epoch,
            retried: false,
            task: None,
            size: raw,
            sealed: None,
        };
        let joins = g.held.as_mut().filter(|h| {
            h.log == self.log
                && h.codec == self.compress
                && h.first + h.events.len() as u64 == self.next_seq
                && h.events.len() + n <= MAX_BATCH_EVENTS
                && h.bytes + raw <= MAX_BATCH_BYTES
        });
        if let Some(h) = joins {
            h.events.extend(self.events.drain(..n));
            h.bytes += raw;
            self.riders += 1;
        } else {
            g.launch();
            let (go, bytes) = tokio::sync::oneshot::channel();
            let sealed = Arc::<std::sync::OnceLock<Bytes>>::default();
            g.held = Some(Held {
                log: self.log.clone(),
                first: self.next_seq,
                events: self.events.drain(..n).collect(),
                bytes: raw,
                codec: self.compress,
                go,
                sealed: sealed.clone(),
                start: Some((self.client.mc.clone(), self.tries.clone(), self.copies)),
            });
            drop(g);
            // (not sent: a task that panicked, its outcome unknown; not reached, `launch` encodes
            // what `hold` kept within the batch limits)
            f.task =
                Some(self.attempt(
                    to,
                    async move { Ok(bytes.await.expect("a batch held is sent")) },
                ));
            f.sealed = Some(sealed);
        }
        self.in_flight.push_back(f);
        self.flying.extend(ids);
        self.flying_bytes += raw;
        self.next_seq += n as u64;
        true
    }

    /// Sends batch `b`, carrying dedup ids `ids`, to its stream's nodes, as one more in flight.
    async fn put_batch(&mut self, ids: Vec<u64>, b: Bytes) {
        // (counted in flight once it is: a flush dropped while it asks a node sent nothing)
        let task = Some(self.spawn_append(b.clone()).await);
        self.flying.extend(&ids);
        self.flying_bytes += b.len();
        let (epoch, retried) = (self.log.epoch, false);
        let f = Flight {
            ids,
            size: b.len(),
            bytes: b,
            epoch,
            retried,
            task,
            sealed: None,
        };
        self.in_flight.push_back(f);
    }

    /// An append of `b` to its stream's nodes, as a task: `append_to`'s attempts until a node
    /// settles it or its deadline passes with its outcome unknown.
    async fn spawn_append(&mut self, b: Bytes) -> tokio::task::JoinHandle<anyhow::Result<()>> {
        let mc = self.client.mc.clone();
        let again = self.moved.swap(false, std::sync::atomic::Ordering::AcqRel);
        let to = match self.home.filter(|_| !again) {
            Some(to) => to,
            None => {
                let hashed = self.client.preferred(&self.log.stream);
                let asked = mc.nodes_and_dedup(&self.log.stream, hashed).await;
                let spread = matches!(asked, Ok((_, None)));
                let its = asked.map(|(its, _)| its);
                let its_nodes = its.as_deref().unwrap_or_default().to_vec();
                // (two of the stream's nodes, as `end` reads them: not the one of a
                // cluster of one, for a client given one node of many)
                if !its_nodes.is_empty() {
                    self.copies = its_nodes.len().min(2) as u8;
                }
                let log = &self.log;
                let to = home(its, hashed, spread.then_some((&log.stream, &log.writer)));
                // (the first attempt is the home: `append_to` tries in this order)
                self.tries = tries(&its_nodes, to.0, mc.node_count());
                to
            }
        };
        self.home = Some(to);
        // its first attempt queued in its node's next frame now, from here, as a held batch's is
        // where `launch` lets it go: a writer's batches leave in sequence whatever thread runs
        // their tasks (`model_send_order`)
        // (a test's answers stand in for the nodes: nothing is sent)
        #[cfg(test)]
        if self.gate.lock().expect("the gate").answer.is_some() {
            self.gate.lock().expect("the gate").busy += 1;
            return self.attempt(to, async move { Ok((b, None)) });
        }
        let first = mc.start_append(&self.tries, &b, self.copies).await;
        self.gate.lock().expect("the gate").busy += 1;
        self.attempt(to, async move { Ok((b, first)) })
    }

    /// An append task: `append_to`'s attempts of the bytes `b` gives, until a node settles it
    /// or its deadline passes with its outcome unknown. Its answer leaves one fewer unanswered
    /// (counted when it was sent), and sends the batch held once fewer than `COALESCE_AT` are.
    fn attempt(
        &self,
        to: (usize, u32),
        b: impl Future<Output = anyhow::Result<(Bytes, Option<mesh::Started>)>> + Send + 'static,
    ) -> tokio::task::JoinHandle<anyhow::Result<()>> {
        let (mc, copies, gate) = (self.client.mc.clone(), self.copies, self.gate.clone());
        let (gone, order) = (self.moved.clone(), self.tries.clone());
        #[cfg(test)]
        let answer = gate.lock().expect("the gate").answer.clone();
        tokio::spawn(async move {
            let (b, first) = b.await?;
            let r = async {
                #[cfg(test)]
                if let Some(a) = answer {
                    return a(b).await;
                }
                mc.append_started(&order, &b, copies, first).await.map(|r| {
                    if moved(to, r.node, r.ack.nodes) {
                        gone.store(true, std::sync::atomic::Ordering::Release);
                    }
                })
            }
            .await;
            let mut g = gate.lock().expect("the gate");
            g.busy -= 1;
            if g.busy < COALESCE_AT {
                g.launch();
            }
            r
        })
    }
}

/// About the most bytes of events an extents consumer rebuilds in one `poll` (and one event
/// whatever its size): `max_bytes` bounds the stored bytes a poll looks at, and an event stored
/// as a few bytes rebuilds to megabytes. Twice the largest read of stored bytes a node gives,
/// so a stream that shares nothing reads as fast as before.
#[cfg(feature = "agents")]
pub const POLL_REBUILT_BYTES: usize = 16 << 20;

/// A cursor this long is folded before a read (`Consumer::fold`); a shorter one costs no
/// request.
const FOLD_AT: usize = crate::proto::MAX_CURSOR_LOGS / 4;
/// From this long, close to what a node takes, a fold is tried before every read, at most
/// once a `FOLD_RETRY`: one that folds little, or that a node down holds up, is tried again
/// while the cursor is near or over the cap and no read grows it.
const FOLD_NEAR: usize = crate::proto::MAX_CURSOR_LOGS - FOLD_AT;
const FOLD_RETRY: std::time::Duration = std::time::Duration::from_secs(1);

/// When a consumer whose cursor is `len` long after a fold (`folded`: it was asked of every
/// node) folds next: at what length, and not before when.
fn next_fold(len: usize, folded: bool, now: std::time::Instant) -> (usize, std::time::Instant) {
    // (once it is longer: writers that each started once fold nothing)
    let step = if folded { FOLD_AT } else { FOLD_AT / 16 };
    let after = if len >= FOLD_NEAR {
        now + FOLD_RETRY
    } else {
        now
    };
    ((len + step).min(FOLD_NEAR), after)
}

/// A node's answer to `Control::Ends`: per writer log (where retention took it to, its end),
/// per writer the epoch it fences below.
type Ends = (BTreeMap<LogId, (u64, u64)>, BTreeMap<String, u64>);

/// Folds `cursor` of `stream` by what each of its nodes says (`Client::ends`; the
/// CursorBound model, Fold). Per writer, an epoch below the one every node fences below takes
/// no new batch (AllNewer); one the cursor stands at the end of on every node (AllEnds,
/// Pending) is read for good. The newest of those it names becomes the writer's mark, and
/// every epoch at or below it is dropped from the cursor, or named at its position if it is
/// not at its end (NameUnread).
fn fold(cursor: &mut Cursor, stream: &str, answers: &[Ends]) {
    let Some(((_, first), rest)) = answers.split_first() else {
        return;
    };
    let mut fence = first.clone();
    for (_, n) in rest {
        fence.retain(|w, f| n.get(w).inspect(|&&x| *f = (*f).min(x)).is_some());
    }
    for (writer, f) in fence {
        let log = |epoch| LogId {
            stream: stream.into(),
            writer: writer.clone(),
            epoch,
        };
        let below = log(0)..log(f);
        let done = |l: &LogId| {
            let at = position(cursor, l).unwrap_or(0);
            let past = |e: &Ends| e.0.get(l).is_none_or(|&(trim, end)| at.max(trim) >= end);
            at == FOLDED || answers.iter().all(past)
        };
        // (the newest it names at its end, its old mark too: a fold only if it drops a log)
        let at_end = cursor.range(below).filter(|x| done(x.0));
        let (mark, drops) = at_end.fold((None, false), |(_, d), (l, &c)| {
            (Some(l.epoch), d || c != FOLDED)
        });
        let Some(mark) = mark.filter(|_| drops) else {
            continue;
        };
        let known = answers
            .iter()
            .flat_map(|a| a.0.range(log(0)..=log(mark)).map(|x| x.0));
        let logs: std::collections::BTreeSet<LogId> = (cursor.range(log(0)..=log(mark)))
            .map(|x| x.0)
            .chain(known)
            .cloned()
            .collect();
        let at: Vec<(LogId, Option<u64>)> = (logs.into_iter())
            .map(|l| {
                (
                    l.clone(),
                    (!done(&l)).then(|| position(cursor, &l).unwrap_or(0)),
                )
            })
            .collect();
        for (l, p) in at {
            match p {
                Some(p) => cursor.insert(l, p),
                None => cursor.remove(&l),
            };
        }
        // (a later mark of a fold when more nodes fenced more says it already)
        if position(cursor, &log(mark)) != Some(FOLDED) {
            cursor.insert(log(mark), FOLDED);
        }
    }
}

/// The logs `cursor` names above their writer's mark that retention took all of on every
/// node, up to its end (the CursorBound model in crates/models/src/cursor.rs, Forget: ForgetAll, ForgetTaken). A node
/// that does not know one holds nothing of it; no answer says nothing is gone.
fn gone(cursor: &Cursor, answers: &[Ends]) -> std::collections::BTreeSet<LogId> {
    let took = |l: &LogId, a: &Ends| a.0.get(l).is_none_or(|&(trim, end)| trim >= end);
    let mut out = std::collections::BTreeSet::new();
    if answers.is_empty() {
        return out;
    }
    // (it, or a later epoch of its writer, at the mark: the fold's). A cursor is in writer
    // then epoch order, so one pass from its end knows whether a later epoch is the mark.
    let (mut writer, mut marked) = (None, false);
    for (l, &at) in cursor.iter().rev() {
        if writer != Some((&l.stream, &l.writer)) {
            (writer, marked) = (Some((&l.stream, &l.writer)), false);
        }
        marked |= at == FOLDED;
        if !marked && answers.iter().all(|a| took(l, a)) {
            out.insert(l.clone());
        }
    }
    out
}

/// Drops from `cursor` the logs of writers that are not fenced (a writer that never comes
/// back) that every one of `rounds`, asked one after the other with no read
/// between (AskThenRead), says are `gone`, if there are more rounds than nodes (Rounds: a
/// node takes a batch once, but after it starts with nothing, so a copy can hide from a round
/// by hopping to a node already asked at most once a node, and once more for a wipe).
/// Unnamed, a log is read from each node's trim on.
fn forget(cursor: &mut Cursor, rounds: &[Vec<Ends>]) {
    // (rounds of one set of nodes: the model's; one that moved meanwhile forgets nothing)
    let Some(first) = rounds.first().filter(|f| rounds.len() > f.len()) else {
        return;
    };
    if rounds.iter().any(|r| r.len() != first.len()) {
        return;
    }
    let mut left = gone(cursor, first);
    for r in &rounds[1..] {
        let g = gone(cursor, r);
        left.retain(|l| g.contains(l));
    }
    for l in left {
        cursor.remove(&l);
    }
}

/// A reader of one stream. Where its nodes keep a dedup window, it delivers a dedup id once
/// within it, by when each batch was accepted.
pub struct Consumer {
    client: Client,
    stream: String,
    group: Option<String>,
    cursor: Cursor,
    /// The length of cursor that is folded next (`fold`), and not before when (`next_fold`).
    fold_at: usize,
    fold_after: std::time::Instant,
    node: usize,
    /// The nodes it reads from (`readers`), and until when they are good for (`NODES_AGE`).
    nodes: Option<(Vec<usize>, std::time::Instant)>,
    /// A chunked consumer: each writer log's event in the making, the position a reader may
    /// resume from (no later than the start of an event not yet yielded), and an error to
    /// report at the next poll.
    chunked: Option<std::collections::HashMap<LogId, Assembly>>,
    /// A chunked consumer that yields appendable messages' parts (`set_deltas`).
    deltas: bool,
    /// An extents consumer: each writer log's arena and event in the making.
    #[cfg(feature = "agents")]
    extents: Option<extents::Readers>,
    resume: Cursor,
    refused: Option<anyhow::Error>,
    /// The ids it delivered within the stream's dedup window, once a node said the window
    ///: a later copy of one is skipped. `rebuilt`: it indexed what its cursor is past.
    seen: Option<Seen>,
    rebuilt: bool,
    /// The most ids its window holds (`set_dedup_max_entries`), below its nodes' cap.
    dedup_cap: u64,
}

/// The most ids a consumer's dedup window holds by default (about 45 B each, about 45 MB), or
/// its nodes' cap if lower (`Consumer::set_dedup_max_entries`).
pub const DEDUP_MAX_ENTRIES: u64 = 1_000_000;

/// The ids a consumer delivered within its stream's dedup window (/// crates/models/src/dedup_read.rs, rule `window`). A stream's log may hold an id twice (dedup at
/// the write path is each node's, and best effort): its consumer skips a later copy. At its cap
/// the oldest quarter goes, and the window shortens past them (`overflowed`: not exact there).
/// The window goes by when a node took each batch (ms, `ReadCursor::times`), never the
/// consumer's clock or event time (an earlier change's review): a node before times says none, and the
/// consumer's wall clock stands in, counted in `untimed`.
/// Limitation: ids leave from the oldest held, in the order held; an id held from a node whose
/// clock runs behind another's waits for those held before it
struct Seen {
    window: std::time::Duration,
    cap: usize,
    /// Each id it holds, by the time of the copy it kept.
    ids: std::collections::HashMap<u64, u64>,
    order: std::collections::VecDeque<(u64, u64)>,
    skipped: u64,
    overflowed: u64,
    /// Its rebuild stopped at its read bound: what it did not read back is not indexed.
    stopped: bool,
    /// Batches a node said no time of: held by the newest node time seen, before any by the
    /// consumer's clock.
    untimed: u64,
    /// The newest time a node said (ms).
    last: Option<u64>,
    /// While a rebuild reads back: the time of the batch past its cursor, the first a poll
    /// reads next; no id is let go by a later time meanwhile (u64::MAX: none).
    hold: u64,
}

/// The consumer's wall clock (ms), where a node said no time.
fn wall_ms() -> u64 {
    (crate::clock::system_now().duration_since(std::time::UNIX_EPOCH))
        .map_or(0, |d| d.as_millis() as u64)
}

impl Seen {
    fn new(window_ms: u64, cap: u64) -> Seen {
        Seen {
            window: std::time::Duration::from_millis(window_ms),
            cap: (cap as usize).max(1),
            ids: Default::default(),
            order: Default::default(),
            skipped: 0,
            overflowed: 0,
            stopped: false,
            untimed: 0,
            last: None,
            hold: u64::MAX,
        }
    }

    /// When a batch came, as its node said (`times`, the batch's place). One it said no time of
    /// (a pack's, a node's before times), counted, goes by the newest node time seen, before
    /// any by the consumer's clock; and those take the first node time that comes (an earlier change's
    /// review: the consumer's clock held them past the window by node time).
    fn at(&mut self, times: Option<&[u64]>, i: usize) -> u64 {
        match times.and_then(|t| t.get(i)).copied().filter(|&t| t > 0) {
            Some(t) => {
                if self.last.is_none() {
                    self.order.iter_mut().for_each(|e| e.1 = t);
                }
                self.last = Some(self.last.map_or(t, |l| l.max(t)));
                t
            }
            None => {
                self.untimed += 1;
                self.last.unwrap_or_else(wall_ms)
            }
        }
    }

    /// Whether `key` is new within the window: then it is kept. A copy skipped is counted.
    fn admit(&mut self, key: &[u8], now: u64) -> bool {
        let new = self.index(key, now);
        self.skipped += !new as u64;
        new
    }

    /// `admit` that counts no copy: a rebuild's, which indexes what it reads back.
    /// Rule `window gap` (crates/models/src/dedup_read.rs): a copy is one within the window of
    /// the one held, whichever came first (a node's batches past the cursor may be older than
    /// ones read back before it, of other logs). Ids are let go by the time read now, never by
    /// one past the cursor's while a rebuild reads back (`hold`).
    /// Limitation: an id holds the newest copy it kept; a third copy within the window of an older
    /// kept one, read out of order, is kept too
    fn index(&mut self, key: &[u8], now: u64) -> bool {
        let w = self.window.as_millis() as u64;
        let by = now.min(self.hold);
        while let Some(&(id, at)) = self.order.front() {
            if by.saturating_sub(at) < w {
                break;
            }
            self.order.pop_front();
            if self.ids.get(&id) == Some(&at) {
                self.ids.remove(&id);
            }
        }
        let id = proto::id_digest(key);
        if self.ids.get(&id).is_some_and(|&at| now.abs_diff(at) < w) {
            return false;
        }
        self.ids.insert(id, now);
        self.order.push_back((id, now));
        if self.ids.len() > self.cap {
            let n = (self.ids.len() / 4).max(1);
            for (id, at) in self.order.drain(..n) {
                if self.ids.get(&id) == Some(&at) {
                    self.ids.remove(&id);
                }
            }
            self.overflowed += n as u64;
        }
        true
    }
}

impl Consumer {
    /// The copies of an id already delivered that this consumer skipped.
    pub fn duplicates_skipped(&self) -> u64 {
        self.seen.as_ref().map_or(0, |s| s.skipped)
    }

    /// The ids its window let go before their time, at its cap (the lower of its nodes'
    /// `dedup_max_entries` and its own): a later copy of one is not skipped.
    pub fn dedup_overflowed(&self) -> u64 {
        self.seen.as_ref().map_or(0, |s| s.overflowed)
    }

    /// Batches whose node said no time of them (a node of a version before times): its window
    /// went by its own clock for those, which is not exact for a reader behind or catching up.
    pub fn dedup_untimed(&self) -> u64 {
        self.seen.as_ref().map_or(0, |s| s.untimed)
    }

    /// Whether its rebuild stopped at its bound (a cap's worth of events read past its cursor)
    /// before it read back the window: a later copy of an id it did not reach is not skipped.
    pub fn dedup_rebuild_stopped(&self) -> bool {
        self.seen.as_ref().is_some_and(|s| s.stopped)
    }

    /// The most ids its dedup window holds, if fewer than its nodes keep: set it before the
    /// first `poll`. `DEDUP_MAX_ENTRIES` by default; past it `dedup_overflowed` counts.
    pub fn set_dedup_max_entries(&mut self, n: u64) {
        self.dedup_cap = n;
    }

    /// Rule `rebuild` (crates/models/src/dedup_read.rs): a consumer that starts past events of
    /// the window (a committed cursor, a kept one) first indexes their ids without delivering
    /// them, so that a later copy of one is skipped. It reads back the logs it is past, from
    /// where each stood a window ago to its cursor; every other log is left out (its position
    /// past its end). Rule `whole`: it reads a node that holds every log up to the cursor's
    /// position, and is false with none up (it waits: one lacking a copy it delivered would
    /// let the other through). At the window's cap it stops, counted in `overflowed`.
    /// Limitation: whole batches are read back, a request for keys only would cost less
    async fn rebuild(
        &mut self,
        window: std::time::Duration,
        nodes: &[usize],
        max_bytes: u32,
    ) -> bool {
        let whole = self.read_back(window, nodes, max_bytes).await;
        if let Some(s) = self.seen.as_mut() {
            s.hold = u64::MAX;
        }
        whole
    }

    /// `rebuild`'s read back, ids let go by no time past the cursor's meanwhile (`Seen::hold`).
    async fn read_back(
        &mut self,
        window: std::time::Duration,
        nodes: &[usize],
        max_bytes: u32,
    ) -> bool {
        if self.cursor.is_empty() {
            return true;
        }
        let end = Control::CursorAt {
            stream: self.stream.clone(),
            time_ms: u64::MAX,
        };
        let mut whole = None;
        for &n in nodes {
            let Ok(ControlResp::Cursor {
                cursor: Some(w), ..
            }) = self.client.mc.control(n, &end).await
            else {
                continue;
            };
            let ends = cursor_from_wire(w, &self.stream);
            // (a folded entry is a writer's older epochs read to their end: not read back)
            let named = self.cursor.iter().filter(|&(_, &to)| to != FOLDED);
            if named
                .into_iter()
                .all(|(log, &to)| ends.get(log).is_some_and(|&e| e >= to))
            {
                whole = Some(n);
                break;
            }
        }
        let Some(node) = whole else {
            return false;
        };
        // (from the window before where it stands, in the node's time: when the node took the
        // first batch past its cursor; none past it, or a node that says no time, now by the
        // consumer's clock, an earlier change's review)
        let probe = Control::ReadCursor {
            stream: self.stream.clone(),
            cursor: cursor_to_wire(&self.cursor, &self.stream),
            max_bytes: 1,
            times: true,
        };
        let body = serde_json::to_vec(&probe).expect("a control request encodes");
        let said = match self.client.mc.call(node, Kind::Control, body.into()).await {
            Ok(f) if f.kind == Kind::TimedBatches => crate::proto::decode_timed_batches(f.body)
                .ok()
                .map(|(t, _)| t.first().copied().filter(|&t| t > 0)),
            _ => None,
        };
        // (no time said, as a batch without one: counted, an earlier change's review)
        let seen = self.seen.as_mut().unwrap();
        seen.untimed += said.is_none() as u64;
        let stands = (said.flatten().or(seen.last)).unwrap_or_else(wall_ms);
        seen.hold = stands;
        let from = stands.saturating_sub(window.as_millis() as u64);
        let at = Control::CursorAt {
            stream: self.stream.clone(),
            time_ms: from,
        };
        let back = match self.client.mc.control(node, &at).await {
            Ok(ControlResp::Cursor {
                cursor: Some(w), ..
            }) => cursor_from_wire(w, &self.stream),
            _ => return false,
        };
        // (the consumer's own cursor, a valid one, with the logs it is past in the window set
        // back: the rest it reads past its position, nothing it indexes, and it stops once the
        // logs it reads back reach the cursor or it read a cap's worth past it, counted)
        let mut req = self.cursor.clone();
        let mut back_to: std::collections::BTreeMap<LogId, u64> = Default::default();
        for (log, &to) in self.cursor.iter().filter(|&(_, &to)| to != FOLDED) {
            if let Some(&at) = back.get(log).filter(|&&at| at < to) {
                req.insert(log.clone(), at);
                back_to.insert(log.clone(), to);
            }
        }
        let mut past = 0usize;
        while !back_to.is_empty() {
            let read = Control::ReadCursor {
                stream: self.stream.clone(),
                cursor: cursor_to_wire(&req, &self.stream),
                max_bytes,
                times: true,
            };
            let body = serde_json::to_vec(&read).expect("a control request encodes");
            let asked = self.client.mc.call(node, Kind::Control, body.into()).await;
            // (nothing more, or no batches, before the logs it reads back reach the cursor: the
            // node does not hold what it said, and the rebuild is not whole)
            let (times, mut body) = match asked.map(|f| (f.kind, f.body)) {
                Ok((Kind::TimedBatches, b)) => match crate::proto::decode_timed_batches(b) {
                    Ok((t, b)) => (Some(t), b),
                    Err(_) => return false,
                },
                Ok((Kind::Batches, b)) => (None, b),
                _ => return false,
            };
            if body.remaining() < 4 {
                return false;
            }
            let seen = self.seen.as_mut().unwrap();
            let mut nth = 0..;
            while body.remaining() >= 4 {
                let nth = nth.next().unwrap_or(0);
                let len = body.get_u32_le() as usize;
                if body.remaining() < len {
                    return false;
                }
                let Ok(b) = Batch::parse(body.split_to(len)) else {
                    return false;
                };
                req.insert(b.id.log.clone(), b.end_seq());
                match back_to.get(&b.id.log) {
                    None => past += b.count as usize,
                    Some(&to) => {
                        let now = seen.at(times.as_deref(), nth);
                        for (i, key) in b.keys().enumerate() {
                            if let Some(k) = key.filter(|_| b.id.first_seq + (i as u64) < to) {
                                seen.index(k, now);
                            }
                        }
                        if b.end_seq() >= to {
                            back_to.remove(&b.id.log);
                        }
                    }
                }
                if past >= seen.cap {
                    seen.stopped = true;
                    return true;
                }
            }
        }
        true
    }

    /// Puts back together the events a chunked producer cut (`Producer::set_chunked`): set it
    /// before the first `poll`. `cursor` and `commit` then give a position at the start of an
    /// event, so a consumer that resumes reads the event it was inside from its first chunk.
    /// An event over `MAX_EVENT_BYTES`, or one without a chunk tag (the stream is not chunked),
    /// is passed over and reported as an error by the next `poll`.
    pub fn set_chunked(&mut self, on: bool) {
        self.chunked = on.then(Default::default);
        self.resume = self.cursor.clone();
    }

    /// Reads appendable messages (`Producer::begin`) part by part as they arrive: set it
    /// before the first `poll`. It includes `set_chunked`, and `poll` yields each stored event
    /// still tagged (`chunks::WHOLE`, `FIRST`, `MIDDLE`, `LAST` or `ABORT`, then its bytes)
    /// with the sequence of its message's first part: an event a chunked producer cut reads
    /// as a message committed. `cursor` and `commit` give the start of the message being
    /// read, so a consumer that resumes gets its parts again from the first.
    #[cfg(feature = "agents")]
    pub fn set_deltas(&mut self, on: bool) {
        self.set_chunked(on);
        self.deltas = on;
    }

    /// Reads the events an extents producer stored (`Producer::set_extents`): set it before
    /// the first `poll`. Wherever the consumer starts, it yields whole events: one in the
    /// middle of an arena first reads the log again from the arena's start (at most
    /// `Extents::reset_events` events, or `Extents::arena_bytes`), and `cursor` and `commit`
    /// give the position after the last event yielded, as without this mode. Events whose
    /// arena's start retention has trimmed are passed over (`passed_over` counts them); a
    /// damaged event, or one that is not of this mode, is an error of the next `poll`, and
    /// its log is read on from its next reset. It holds each writer log's arena and last
    /// event, at most about `extents::READER_BYTES` over the stream's logs.
    #[cfg(feature = "agents")]
    pub fn set_extents(&mut self, on: bool) {
        self.extents = on.then(Default::default);
        self.resume = self.cursor.clone();
    }

    /// Events an extents consumer passed over.
    #[cfg(feature = "agents")]
    pub fn passed_over(&self) -> u64 {
        self.extents.as_ref().map_or(0, |r| r.passed_over)
    }

    /// The next events (about `max_bytes` of batches), per writer in sequence order; empty when
    /// caught up. Fails over to the next node on an error. A consumer with a dedup window that
    /// starts past events (a committed or kept cursor) first reads back its window from a node
    /// that holds everything its cursor is past; while none does (one is down, or behind, till
    /// repair), it returns an error saying it "waits", delivering nothing: transient, poll again
    /// after a moment.
    pub async fn poll(&mut self, max_bytes: u32) -> Result<Vec<Event>> {
        self.poll_(max_bytes).await.map_err(Error)
    }

    async fn poll_(&mut self, max_bytes: u32) -> anyhow::Result<Vec<Event>> {
        // a batch can hold no event for this reader (dedup dropped them all, or the cursor is
        // past them): read on, so an empty poll still means caught up
        if let Some(e) = self.refused.take() {
            return Err(e);
        }
        loop {
            match self.poll_batches(max_bytes).await? {
                Some(evs) if evs.is_empty() => continue,
                evs => return Ok(evs.unwrap_or_default()),
            }
        }
    }

    /// An event this poll's reads refused (one it cannot decode or put together), said by
    /// the next poll: for a reader that hands its events on with its position (the HTTP
    /// door), and must say the refusal instead of a position past it.
    pub fn take_refused(&mut self) -> Option<Error> {
        self.refused.take().map(Error)
    }

    /// One read: None when no node had a batch past the cursor.
    async fn poll_batches(&mut self, max_bytes: u32) -> anyhow::Result<Option<Vec<Event>>> {
        // a cursor that names a log per writer start is folded before a node refuses it, and
        // one that was kept that long (a group's, a checkpoint's) before it is read from
        let now = crate::clock::now();
        if self.cursor.len() >= self.fold_at && now >= self.fold_after {
            let answers = self.client.ends(&self.stream).await;
            if let Ok(a) = &answers {
                fold(&mut self.cursor, &self.stream, a);
                fold(&mut self.resume, &self.stream, a);
                // (more rounds only for what the first says retention took; `resume` stands at
                // or behind the cursor, so it has nothing gone the cursor has not)
                let rounds =
                    (self.client.rounds(&self.stream, &self.cursor, a).await).unwrap_or_default();
                forget(&mut self.cursor, &rounds);
                forget(&mut self.resume, &rounds);
            }
            let len = self.cursor.len();
            (self.fold_at, self.fold_after) = next_fold(len, answers.is_ok(), now);
        }
        // a cursor still over what a node reads from is not sent, as every node would refuse
        // it: the poll gets nothing, and the next folds again, a `FOLD_RETRY` on, till
        // retention took enough of it on every node (the CursorBound model in crates/models/src/cursor.rs, Hold).
        // While more writer logs than that are live, or a node down holds the fold up, the
        // reader reads nothing (spec/README.md, Not verified)
        if self.cursor.len() > crate::proto::MAX_CURSOR_LOGS {
            return Ok(None);
        }
        let mc = self.client.mc.clone();
        // (until when they are good for: no later than that)
        let now = crate::clock::now();
        let good = |n: &(Vec<usize>, std::time::Instant)| n.1.checked_duration_since(now).is_some();
        let nodes = match self.nodes.take().filter(good) {
            Some(nodes) => nodes,
            None => {
                let its = mc.nodes_and_dedup(&self.stream, self.node).await;
                if let Ok((_, Some((window_ms, cap)))) = &its {
                    let cap = (*cap).min(self.dedup_cap);
                    self.seen.get_or_insert_with(|| Seen::new(*window_ms, cap));
                }
                // rule `known` (crates/models/src/dedup_read.rs): no node said whether the stream
                // keeps a window; read without it, a copy it would skip is delivered
                if waits_for_window(its.is_ok(), self.seen.is_some(), self.dedup_cap) {
                    anyhow::bail!(
                        "a read of {} waits for a node that says its dedup window",
                        self.stream
                    );
                }
                let its = readers(its.map(|i| i.0), mc.node_count(), self.node);
                (its, now + NODES_AGE)
            }
        };
        // (before its first delivery: what its cursor is past, indexed, rule `rebuild`)
        if let Some(window) = self
            .seen
            .as_ref()
            .map(|s| s.window)
            .filter(|_| !self.rebuilt)
        {
            // (not caught up: it waits for a node that holds what its cursor covers)
            if !self.rebuild(window, &nodes.0, max_bytes).await {
                self.nodes = Some(nodes);
                anyhow::bail!(
                    "a read of {} waits for a node that holds what its cursor is past, to read \
                     back its dedup window",
                    self.stream
                );
            }
            self.rebuilt = true;
        }
        // (a consumer with a window asks when the nodes took each batch: its window's time)
        let req = Control::ReadCursor {
            stream: self.stream.clone(),
            cursor: cursor_to_wire(&self.cursor, &self.stream),
            max_bytes,
            times: self.seen.is_some(),
        };
        let body = Bytes::from(serde_json::to_vec(&req)?);
        let (mut last, mut answered) = (None, 0);
        // a node with nothing past the cursor may be behind (an acked batch is on 2 of 3): caught
        // up only when none of the stream's nodes has more, and enough of them said so that one
        // holds a copy of every acked batch, as `end` counts them (`EndCoversAcked`: any
        // n - copies + 1). Limitation: an empty poll asks each of them; ask the merged end
        // (`Client::end`) first if tailing readers' empty polls cost too much
        let n = nodes.0.len();
        let need = n - n.min(2) + 1; // the producers' copies: n.min(2)
        for &node in &nodes.0 {
            match mc.call(node, Kind::Control, body.clone()).await {
                Ok(f) if matches!(f.kind, Kind::Batches | Kind::TimedBatches) => {
                    // (an answer whose times do not read: the next node, as one that does not
                    // answer, an earlier change's review)
                    let (times, body) = match f.kind {
                        Kind::TimedBatches => match crate::proto::decode_timed_batches(f.body) {
                            Ok((t, b)) => (Some(t), b),
                            Err(e) => {
                                last = Some(e);
                                continue;
                            }
                        },
                        _ => (None, f.body),
                    };
                    answered += 1;
                    if let Some(evs) = self.take(body, times.as_deref())? {
                        self.node = node;
                        self.nodes = Some(nodes);
                        return Ok(Some(evs));
                    }
                }
                Ok(f) => last = Some(anyhow::anyhow!("unexpected {:?}", f.kind)),
                Err(e) => last = Some(e),
            }
        }
        // (a node that did not answer may be one the stream has left: asked for again)
        self.nodes = last.is_none().then_some(nodes);
        if answered >= need {
            return Ok(None);
        }
        Err(last.unwrap_or_else(|| anyhow::anyhow!("no nodes"))).with_context(|| {
            format!(
                "a read of {} needs {need} nodes, {answered} answered",
                self.stream
            )
        })
    }

    /// The events of a read's batches; `times`: when the node took each (`TimedBatches`).
    fn take(
        &mut self,
        mut body: Bytes,
        times: Option<&[u64]>,
    ) -> anyhow::Result<Option<Vec<Event>>> {
        if body.remaining() < 4 {
            return Ok(None);
        }
        let mut out = vec![];
        // writer logs an extents reader goes back in: the rest of this read is not theirs
        #[cfg(feature = "agents")]
        let mut rewound = std::collections::HashSet::new();
        #[cfg(feature = "agents")]
        let mut room = POLL_REBUILT_BYTES;
        let mut nth = 0..;
        while body.remaining() >= 4 {
            let len = body.get_u32_le() as usize;
            anyhow::ensure!(body.remaining() >= len, "truncated batches");
            let b = Batch::parse(body.split_to(len))?;
            let nth = nth.next().unwrap_or(0);
            #[cfg(feature = "agents")]
            if rewound.contains(&b.id.log) {
                continue;
            }
            let from = self.cursor.get(&b.id.log).copied().unwrap_or(0);
            let events = b.try_events()?.into_iter().filter(|e| e.seq >= from);
            self.cursor.insert(b.id.log.clone(), b.end_seq());
            // (an owner's log holds its events raw, whoever wrote it: never an extents log)
            let owned = b.id.log.writer == crate::proto::OWNER;
            #[cfg(feature = "agents")]
            if let Some(readers) = self.extents.as_mut().filter(|_| !owned) {
                let back = readers.batch(&b.id.log, events, &mut out, &mut room);
                if let Some(to) = back {
                    self.cursor.insert(b.id.log.clone(), to);
                    rewound.insert(b.id.log.clone());
                }
                // (a reader that goes back for an arena resumes where it did before)
                if back.is_none() || room == 0 {
                    let at = readers.resume(&b.id.log).unwrap_or(b.end_seq());
                    // (a consumer that starts past a batch's last event reads none of it)
                    let resume = self.resume.entry(b.id.log.clone()).or_insert(0);
                    *resume = at.max(*resume);
                }
                self.refused = self.refused.take().or(readers.take_error());
                if room == 0 {
                    // rebuilt enough: the batches after this one were not looked at, and the
                    // next poll reads them
                    break;
                }
                continue;
            }
            let Some(logs) = self.chunked.as_mut().filter(|_| !owned) else {
                // (an extents reader's position is `resume`)
                self.resume.insert(b.id.log.clone(), b.end_seq());
                match self.seen.as_mut() {
                    // (each event's key is the batch's at its place)
                    Some(seen) => {
                        let keys: Vec<Option<&[u8]>> = b.keys().collect();
                        let now = seen.at(times, nth);
                        let key = |e: &Event| keys[(e.seq - b.id.first_seq) as usize];
                        out.extend(events.filter(|e| key(e).is_none_or(|k| seen.admit(k, now))));
                    }
                    None => out.extend(events),
                }
                continue;
            };
            let deltas = self.deltas;
            let a = (logs.entry(b.id.log.clone())).or_insert_with(|| {
                if deltas {
                    Assembly::deltas()
                } else {
                    Default::default()
                }
            });
            for e in events {
                match a.push(e) {
                    Ok(whole) => out.extend(whole),
                    Err(e) => self.refused = self.refused.take().or(Some(e)),
                }
            }
            let at = a.boundary().unwrap_or(b.end_seq());
            self.resume.insert(b.id.log.clone(), at);
        }
        Ok(Some(out))
    }

    /// Where the consumer is: a position valid on every node.
    pub fn cursor(&self) -> &Cursor {
        #[cfg(feature = "agents")]
        let extents = self.extents.is_some();
        #[cfg(not(feature = "agents"))]
        let extents = false;
        match self.chunked.is_some() || extents {
            true => &self.resume,
            false => &self.cursor,
        }
    }

    /// Where the consumer's reads stand: past the chunks it holds of an event not yet whole,
    /// which `cursor` is not. For waiting on the stream's next batch (`Client::tail` from
    /// here wakes for a batch the consumer has not read); never a position to resume from.
    pub fn read_position(&self) -> &Cursor {
        &self.cursor
    }

    /// Stores the position as the group's (after the caller has made what it read durable).
    pub async fn commit(&self) -> Result<()> {
        self.commit_().await.map_err(Error)
    }

    async fn commit_(&self) -> anyhow::Result<()> {
        let group = self
            .group
            .as_deref()
            .context("a consumer_at has no group to commit to")?;
        self.client
            .commit_(group, &self.stream, self.cursor())
            .await
    }
}

/// Where a producer sends and a consumer reads, as properties of the answers a cluster gives
/// about a stream's nodes.
#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    /// Why: an application sizes the frames of appends its nodes take (`MeshClient::
    /// append_window`), or turns them off with 0; a window set on a client in use would race
    /// its appends, and is refused.
    #[test]
    fn the_append_window_is_set_on_a_client_not_yet_shared() {
        let mut c = Client::connect(&["tcp://127.0.0.1:1"], "t").unwrap();
        assert_eq!(c.mc.append_window, 8);
        c.set_append_window(0).unwrap();
        assert_eq!(c.mc.append_window, 0);
        let _shared = c.mc.clone();
        assert!(c.set_append_window(2).is_err());
    }

    /// Why: the SDK fails with its own error type, so its API names no error crate a caller
    /// would have to match: a `std::error::Error` that keeps its causes (`{:#}`, `source`),
    /// says a node's refusal of an owner as one (`refused`), and gives back an error the
    /// caller passed through it (a fork's `charge`).
    #[test]
    fn an_error_is_the_sdks_own_and_keeps_what_it_carries() {
        let e: Error = Client::connect(&["nowhere"], "t")
            .err()
            .expect("no address");
        assert!(!(&e as &dyn std::error::Error).to_string().is_empty());
        let ca = std::path::Path::new("/no/such/ca.pem");
        assert!(format!("{:#}", trust_ca(ca).unwrap_err()).contains("/no/such/ca.pem"));
        let r = Error(anyhow::Error::new(Refused::Fenced(7)).context("2 of the 3 nodes needed"));
        assert_eq!(r.refused(), Some(&Refused::Fenced(7)));
        assert_eq!(r.to_string(), "2 of the 3 nodes needed");
        let fenced = Refused::Fenced(7).to_string();
        assert_eq!(
            format!("{r:#}"),
            format!("2 of the 3 nodes needed: {fenced}")
        );
        let source = std::error::Error::source(&r).map(|s| s.to_string());
        assert_eq!(source, Some(fenced));
        assert!(format!("{r:?}").contains("Caused by"));
        let theirs = Error::new(std::io::Error::other("quota"));
        assert_eq!(theirs.refused(), None);
        assert!(theirs.downcast_ref::<std::io::Error>().is_some());
        assert_eq!(
            theirs.downcast::<std::io::Error>().unwrap().to_string(),
            "quota"
        );
        assert!(
            Error::new(std::io::Error::other("x"))
                .downcast::<Refused>()
                .is_err()
        );
        #[cfg(feature = "agents")]
        {
            let f = Error(owned::ForkRefused::BeyondEnd(3).into());
            assert_eq!(f.fork_refused(), Some(&owned::ForkRefused::BeyondEnd(3)));
            assert_eq!(r.fork_refused(), None);
        }
    }

    /// Why: a refused append stored none of its batch, and the producer goes on in a new
    /// epoch without sending it again: `sync` (and `flush`) must say so as such
    /// (`Error::append_refused`), or the caller takes it for an outcome unknown that the
    /// producer retries, and its events are lost silently.
    #[tokio::test]
    async fn a_refused_append_is_said_as_refused_by_sync() {
        let client = Client::connect(&["tcp://127.0.0.1:1"], "tok").unwrap();
        let mut p = client.producer("s", "w");
        p.fly_as(
            vec![],
            b"a",
            false,
            refused_with(proto::AckStatus::Rejected),
        );
        let e = p.sync().await.unwrap_err();
        assert!(e.append_refused(), "{e:#}");
        assert_eq!(p.in_flight(), 0, "nothing of it is sent again");
        p.fly_as(vec![], b"b", false, Err(anyhow::anyhow!("outcome unknown")));
        let e = p.sync().await.unwrap_err();
        assert!(
            !e.append_refused() && e.refused().is_none() && e.still_in_flight(),
            "{e:#}"
        );
    }

    /// Why (the Resume model's rule A): a commit says the generation its client resumed with;
    /// a rewind is the next generation, which a commit of the generation before, from a client
    /// that resumed before it, does not undo, though a node takes it last. A scripted node of
    /// one copy that keeps the join of its commits (`join_positions`), as `apply_compacted`
    /// does.
    #[tokio::test]
    async fn a_rewind_is_the_next_generation_and_a_commit_of_the_one_before_does_not_undo_it() {
        use crate::proto::{Frame, Member};
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node = format!("tcp://{}", l.local_addr().unwrap());
        let sent = Arc::new(std::sync::Mutex::new(vec![]));
        let seen = sent.clone();
        let kept: Arc<std::sync::Mutex<Option<cursor::Position>>> = Arc::default();
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let (seen, kept) = (seen.clone(), kept.clone());
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        let r = match f.kind {
                            Kind::Hello => crate::proto::PEER_PROTOCOL.to_le_bytes().to_vec(),
                            _ => serde_json::to_vec(
                                &match serde_json::from_slice(&f.body).unwrap() {
                                    Control::Nodes { .. } => ControlResp::Nodes {
                                        nodes: vec![Member {
                                            id: 0,
                                            domain: "".into(),
                                            addr: "".into(),
                                        }],
                                        dedup: None,
                                    },
                                    Control::Commit {
                                        cursor, generation, ..
                                    } => {
                                        seen.lock().unwrap().push(generation);
                                        let mut kept = kept.lock().unwrap();
                                        let joined = match kept.take() {
                                            Some(k) => {
                                                cursor::join_positions(k, (generation, cursor))
                                            }
                                            None => (generation, cursor),
                                        };
                                        *kept = Some(joined);
                                        ControlResp::Committed
                                    }
                                    Control::Position { .. } => {
                                        let kept = kept.lock().unwrap();
                                        ControlResp::Cursor {
                                            order: vec![],
                                            cursor: kept.as_ref().map(|k| k.1.clone()),
                                            generation: kept.as_ref().map_or(0, |k| k.0),
                                        }
                                    }
                                    c => panic!("{c:?}"),
                                },
                            )
                            .unwrap(),
                        };
                        let kind = if f.kind == Kind::Hello {
                            Kind::Ack
                        } else {
                            Kind::ControlResp
                        };
                        let mut b = bytes::BytesMut::new();
                        Frame::new(kind, f.req_id, r.into()).encode_into(&mut b);
                        c.write_all(&b).await.unwrap();
                    }
                });
            }
        });
        let at = |s: u64| cursor_from_wire(vec![("w".into(), 1, s)], "s");
        let (reader, late) = (
            Client::connect(&[&node], "t").unwrap(),
            Client::connect(&[&node], "t").unwrap(),
        );
        reader.commit("g", "s", &at(5)).await.unwrap();
        late.position("g", "s").await.unwrap();
        reader.commit("g", "s", &at(9)).await.unwrap();
        reader.rewind("g", "s", &Cursor::new()).await.unwrap();
        // (resumed before the rewind: its commit, though stamped after it, moves nothing)
        late.commit("g", "s", &at(7)).await.unwrap();
        reader.commit("g", "s", &at(2)).await.unwrap();
        assert_eq!(*sent.lock().unwrap(), [0, 0, 1, 0, 1]);
        let back = Client::connect(&[&node], "t").unwrap();
        let p = back.position("g", "s").await.unwrap();
        assert_eq!((p.0, p.2), (Some(vec![("w".into(), 1, 2)]), 1));
    }

    /// Why: a group resumes where it committed (`Client::commit`, `Start::Committed`), and one
    /// with nothing committed starts where it is told: the stream's end as its nodes say it
    /// (`Client::end`, `Start::End`). A scripted node of one copy, which keeps what it is
    /// committed.
    #[tokio::test]
    async fn a_group_resumes_where_it_committed_and_else_at_the_end() {
        use crate::proto::{Frame, Member};
        use tokio::io::AsyncWriteExt;
        let ended: proto::WireCursor = vec![("w".into(), 7, 42)];
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node = format!("tcp://{}", l.local_addr().unwrap());
        let end = ended.clone();
        tokio::spawn(async move {
            let mut kept = None;
            while let Ok((mut c, _)) = l.accept().await {
                let mut buf = bytes::BytesMut::new();
                while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                    let r = match f.kind {
                        Kind::Hello => crate::proto::PEER_PROTOCOL.to_le_bytes().to_vec(),
                        _ => serde_json::to_vec(&match serde_json::from_slice(&f.body).unwrap() {
                            Control::Nodes { .. } => ControlResp::Nodes {
                                nodes: vec![Member {
                                    id: 0,
                                    domain: "".into(),
                                    addr: "".into(),
                                }],
                                dedup: None,
                            },
                            Control::CursorAt { .. } => ControlResp::Cursor {
                                order: vec![],
                                cursor: Some(end.clone()),
                                generation: 0,
                            },
                            Control::Commit { cursor, .. } => {
                                kept = Some(cursor);
                                ControlResp::Committed
                            }
                            Control::Position { .. } => ControlResp::Cursor {
                                order: vec![],
                                cursor: kept.clone(),
                                generation: 0,
                            },
                            c => panic!("{c:?}"),
                        })
                        .unwrap(),
                    };
                    let kind = if f.kind == Kind::Hello {
                        Kind::Ack
                    } else {
                        Kind::ControlResp
                    };
                    let mut b = bytes::BytesMut::new();
                    Frame::new(kind, f.req_id, r.into()).encode_into(&mut b);
                    c.write_all(&b).await.unwrap();
                }
            }
        });
        let client = Client::connect(&[node], "t").unwrap();
        let at_end = cursor_from_wire(ended, "s");
        assert_eq!(client.end("s").await.unwrap(), at_end);
        let or_end = || Start::Committed {
            or: Box::new(Start::End),
        };
        let fresh = client.consumer("s", "g", or_end()).await.unwrap();
        assert_eq!(fresh.cursor(), &at_end);
        let mut mine = Cursor::new();
        mine.insert(
            LogId {
                stream: "s".into(),
                writer: "v".into(),
                epoch: 3,
            },
            5,
        );
        client.commit("g", "s", &mine).await.unwrap();
        let resumed = client.consumer("s", "g", or_end()).await.unwrap();
        assert_eq!(resumed.cursor(), &mine);
    }

    /// Why: a feed of several streams opens as a tail does (`Client::subscribe_many`): on the
    /// first stream's preferred node, and on the next when that one is not up; with none up,
    /// it says so.
    #[tokio::test]
    async fn a_feed_of_several_streams_opens_on_the_next_node_when_its_own_is_down() {
        use crate::proto::{FeedChanged, Frame, SubscribeMany};
        use tokio::io::AsyncWriteExt;
        // (a port nothing listens on: refused at once)
        let dead = || {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            format!("tcp://{}", l.local_addr().unwrap())
        };
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up = format!("tcp://{}", l.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let mut buf = bytes::BytesMut::new();
                while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                    let out = match f.kind {
                        Kind::Hello => Frame::new(
                            Kind::Ack,
                            f.req_id,
                            crate::proto::PEER_PROTOCOL.to_le_bytes().to_vec().into(),
                        ),
                        _ => {
                            let ch: SubscribeMany = serde_json::from_slice(&f.body).unwrap();
                            let done = FeedChanged {
                                added: ch.add,
                                ..Default::default()
                            };
                            let body = serde_json::to_vec(&done).unwrap();
                            Frame::new(Kind::ControlResp, f.req_id, body.into())
                        }
                    };
                    let mut b = bytes::BytesMut::new();
                    out.encode_into(&mut b);
                    c.write_all(&b).await.unwrap();
                }
            }
        });
        let nodes = [dead(), up, dead()];
        let client = Client::connect(&nodes, "t").unwrap();
        // a stream whose preferred node is each of the dead ones: the next is up, or the one after
        for want in [0, 2] {
            let s = (0..64)
                .map(|i| format!("s{i}"))
                .find(|s| client.preferred(s) == want)
                .unwrap();
            let mut many = client
                .subscribe_many(std::slice::from_ref(&s))
                .await
                .unwrap();
            many.next().await.unwrap().unwrap();
            assert_eq!(
                many.members().iter().collect::<Vec<_>>(),
                [&s],
                "node {want}"
            );
        }
        let none = Client::connect(&[dead(), dead()], "t").unwrap();
        let e = none
            .subscribe_many(&["s".into()])
            .await
            .err()
            .expect("none up");
        assert!(e.to_string().contains("no node took the feed"), "{e}");
    }

    /// Three stand-in nodes for a delete: node 0, the stream's, answers a delete with
    /// `answer` (none: it takes it and never answers, and the others' floor becomes `raised`),
    /// and the floor as `lag`; nodes 1 and 2 answer the floor as `others` holds it.
    async fn delete_nodes(answer: Option<u64>, lag: u64, others: u64, raised: u64) -> Vec<String> {
        use crate::proto::Frame;
        use std::sync::atomic::{AtomicU64, Ordering};
        use tokio::io::AsyncWriteExt;
        let floor = Arc::new(AtomicU64::new(others));
        let mut addrs = vec![];
        for node in 0..3 {
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            addrs.push(format!("tcp://{}", l.local_addr().unwrap()));
            let floor = floor.clone();
            tokio::spawn(async move {
                while let Ok((mut c, _)) = l.accept().await {
                    let floor = floor.clone();
                    tokio::spawn(async move {
                        let mut buf = bytes::BytesMut::new();
                        while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                            let r = |r: ControlResp| {
                                let body = serde_json::to_vec(&r).unwrap();
                                Frame::new(Kind::ControlResp, f.req_id, body.into())
                            };
                            let out = match f.kind {
                                Kind::Hello => Frame::new(
                                    Kind::Ack,
                                    f.req_id,
                                    crate::proto::PEER_PROTOCOL.to_le_bytes().to_vec().into(),
                                ),
                                _ => match serde_json::from_slice(&f.body).unwrap() {
                                    Control::Floor { .. } if node == 0 => {
                                        r(ControlResp::Deleted { epoch: lag })
                                    }
                                    Control::Floor { .. } => r(ControlResp::Deleted {
                                        epoch: floor.load(Ordering::Relaxed),
                                    }),
                                    Control::Delete { .. } | Control::DeleteOwned { .. } => {
                                        match answer {
                                            Some(epoch) => r(ControlResp::Deleted { epoch }),
                                            None => {
                                                floor.store(raised, Ordering::Relaxed);
                                                continue;
                                            }
                                        }
                                    }
                                    c => panic!("{c:?}"),
                                },
                            };
                            let mut b = bytes::BytesMut::new();
                            out.encode_into(&mut b);
                            c.write_all(&b).await.unwrap();
                        }
                    });
                }
            });
        }
        addrs
    }

    /// Why: a delete applied twice deletes a writer that started in between, so the SDK sends
    /// it to one node at most. When that node does not answer, the stream's floor
    /// asked of another says whether it took effect: risen since before the delete was sent,
    /// the delete's answer; not risen, the outcome is unknown and the error says what to ask.
    #[tokio::test]
    async fn a_delete_whose_node_does_not_answer_is_told_by_the_floor_of_another() {
        let sdk = |nodes: Vec<String>| {
            let c =
                Client::connect_with_timeout(&nodes, "t", std::time::Duration::from_millis(300));
            c.unwrap()
        };
        let nodes = delete_nodes(None, 2, 3, 3).await;
        let s = (0..64)
            .map(|i| format!("s{i}"))
            .find(|s| sdk(nodes.clone()).preferred(s) == 0)
            .unwrap();
        // answered: its answer
        let c = sdk(delete_nodes(Some(5), 2, 3, 3).await);
        assert_eq!(c.delete(&s).await.unwrap(), 5);
        assert_eq!(
            c.delete_owned(&s, 9).await.unwrap(),
            5,
            "an owner's, the same"
        );
        assert_eq!(c.deleted_below(&s).await.unwrap(), 2, "the stream's node's");
        // not answered, the floor risen at the next node: done
        let c = sdk(delete_nodes(None, 2, 3, 7).await);
        assert_eq!(c.delete(&s).await.unwrap(), 7);
        // not answered, the floor as it was: unknown
        let c = sdk(delete_nodes(None, 2, 3, 3).await);
        let e = format!("{:#}", c.delete(&s).await.unwrap_err());
        assert!(
            e.contains("outcome unknown") && e.contains("deleted_below"),
            "{e}"
        );
        // nor lower
        let c = sdk(delete_nodes(None, 2, 3, 1).await);
        assert!(c.delete(&s).await.is_err());
    }

    /// Why: a failed append says nothing of the batches still in flight. Forgetting their ids
    /// with it let the application's re-send of an event (most likely right after an error)
    /// leave beside the batch carrying its first copy, and reach the node first.
    #[tokio::test]
    async fn a_failed_batch_frees_its_own_ids_and_no_others() {
        let mut p = Client::connect(&["tcp://127.0.0.1:1"], "tok")
            .unwrap()
            .producer("s", "w");
        p.flying.extend([3]);
        p.fly_as(
            vec![2],
            b"a",
            false,
            refused_with(proto::AckStatus::Rejected),
        );
        p.fly_as(vec![1], b"b", false, Ok(()));
        assert!(p.take_oldest().await.is_err());
        assert_eq!(p.flying, [1, 3].into());
        assert!(p.take_oldest().await.is_err(), "past the refused one");
        assert_eq!(p.flying, [3].into());
    }

    /// Why: a cursor reads a writer log only as far as it goes on without a gap. A batch
    /// whose outcome is unknown is sent again as it was, in its place (it may be stored: the
    /// same bytes are a duplicate, never a second copy); one refused is stored nowhere, and the
    /// producer goes on in a new epoch of its writer from sequence 0, so no batch it sends after
    /// lies past a gap. An extents producer still stops at a failure.
    #[tokio::test]
    async fn a_failed_batch_is_sent_again_or_its_log_left_for_a_new_epoch() {
        let client = Client::connect(&["tcp://127.0.0.1:1"], "tok").unwrap();
        let mut p = client.producer("s", "w");
        (p.next_seq, p.log.epoch) = (5, 7);
        p.fly_as(
            vec![9],
            b"batch",
            false,
            Err(anyhow::anyhow!("outcome unknown")),
        );
        assert!(p.take_oldest().await.unwrap_err().is::<StillInFlight>());
        let f = &p.in_flight[0];
        assert!(f.retried && f.bytes == b"batch"[..] && p.flying.contains(&9));
        assert_eq!(
            (p.next_seq, p.log.epoch),
            (5, 7),
            "the same log, the same bytes again"
        );
        p.in_flight.clear();
        p.fly_as(
            vec![],
            b"x",
            false,
            refused_with(proto::AckStatus::Rejected),
        );
        assert!(p.take_oldest().await.is_err());
        assert!(
            p.next_seq == 0 && p.log.epoch > 7,
            "{:?} at {}",
            p.log,
            p.next_seq
        );
        assert!(p.failed.is_none());
        // (an epoch ahead of this clock, a writer's from another machine: one past it still)
        p.log.epoch = u64::MAX / 2;
        p.fly_as(
            vec![],
            b"x",
            false,
            refused_with(proto::AckStatus::Conflict),
        );
        assert!(p.take_oldest().await.is_err());
        assert_eq!(p.log.epoch, u64::MAX / 2 + 1);
        #[cfg(feature = "agents")]
        {
            let mut x = client.producer("s", "x");
            x.set_extents(Some(Default::default()));
            x.fly_as(vec![], b"x", false, Err(anyhow::anyhow!("down")));
            assert!(x.take_oldest().await.is_err());
            assert!(
                x.failed.is_some() && x.in_flight() == 0,
                "an extents producer stops"
            );
        }
    }

    /// Why: a producer whose nodes do not say where its stream is (here, none answers)
    /// tries every node, from the hashed one (`tries`), and fails with the outcome unknown
    /// at its deadline, not passing over the nodes it was given.
    #[tokio::test]
    async fn a_producer_no_node_answers_tries_every_node_and_fails_unknown() {
        let mut client =
            Client::connect(&["tcp://127.0.0.1:1", "tcp://127.0.0.1:2"], "tok").unwrap();
        client
            .set_append_deadline(std::time::Duration::from_millis(200))
            .unwrap();
        let mut p = client.producer("s", "w");
        p.send(0, b"id", b"x");
        let e = format!("{:#}", p.sync().await.unwrap_err());
        assert!(
            e.contains("outcome unknown") && !e.contains("after 1 attempts"),
            "{e}"
        );
    }

    /// Why: a producer's batches go with the block it is set to (zstd by default: PCZ3, lz4:
    /// PCZ2, none), and read back as sent: a producer set to zstd that wrote lz4 would store 1.5 times the
    /// bytes it was asked to save.
    #[tokio::test]
    async fn a_producer_compresses_its_batches_as_it_is_set_to() {
        let mut client = Client::connect(&["tcp://127.0.0.1:1"], "tok").unwrap();
        (client.set_append_deadline(std::time::Duration::from_millis(50))).unwrap();
        // (zstd unless set otherwise)
        let mut p = client.producer("s", "w");
        p.send(1, b"", b"x");
        assert!(p.sync().await.is_err());
        assert_eq!(&p.in_flight[0].bytes[..4], proto::BATCH_MAGIC_ZSTD);
        for (codec, magic) in [
            (None, proto::BATCH_MAGIC),
            (Some(BatchCodec::Lz4), proto::BATCH_MAGIC_Z),
            (Some(BatchCodec::Zstd), proto::BATCH_MAGIC_ZSTD),
        ] {
            let mut p = client.producer("s", "w");
            match codec {
                None => p.set_compression(false),
                Some(c) => p.set_batch_codec(c),
            }
            p.send(1, b"", &[7; 300]);
            p.send(2, b"k", b"x");
            // (no node answers: the batch waits in flight as it was encoded)
            assert!(p.sync().await.is_err());
            let b = Batch::parse(p.in_flight[0].bytes.clone()).unwrap();
            assert_eq!(&b.bytes[..4], magic, "{codec:?}");
            let evs: Vec<_> = b.events().map(|e| (e.event_time_us, e.payload)).collect();
            assert_eq!(evs, [(1, Bytes::from(vec![7; 300])), (2, Bytes::from("x"))]);
        }
    }

    /// Why: a takeover's epoch (`Client::own`) is the clock's when it is asked for, as a
    /// producer's is: an owner taken over later is above every one before it, and nodes fence
    /// the older off. A takeover that promised an older or a zero epoch would be refused by
    /// every node, or fence off nothing.
    #[tokio::test]
    async fn a_takeover_promises_the_clock_s_epoch() {
        use crate::proto::{Frame, Member};
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        let promised = Arc::new(parking_lot::Mutex::new(vec![]));
        let p = promised.clone();
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let p = p.clone();
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        let json = |r: ControlResp| {
                            let body = serde_json::to_vec(&r).unwrap();
                            Frame::new(Kind::ControlResp, f.req_id, body.into())
                        };
                        let out = match f.kind {
                            Kind::Hello => Frame::new(
                                Kind::Hello,
                                f.req_id,
                                crate::proto::PEER_PROTOCOL.to_le_bytes().to_vec().into(),
                            ),
                            _ => match serde_json::from_slice::<Control>(&f.body).unwrap() {
                                Control::Nodes { .. } => {
                                    let m = Member {
                                        id: 0,
                                        domain: String::new(),
                                        addr: String::new(),
                                    };
                                    json(ControlResp::Nodes {
                                        nodes: vec![m],
                                        dedup: None,
                                    })
                                }
                                Control::Promise { epoch, .. } => {
                                    p.lock().push(epoch);
                                    // (no copy: the takeover is refused, its promise is read)
                                    json(ControlResp::Nodes {
                                        nodes: vec![],
                                        dedup: None,
                                    })
                                }
                                other => panic!("{other:?}"),
                            },
                        };
                        let mut b = bytes::BytesMut::new();
                        out.encode_into(&mut b);
                        if c.write_all(&b).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        let client = Client::connect(&[addr.as_str()], "tok").unwrap();
        let before = crate::clock::epoch_nanos();
        assert!(client.own("s").await.is_err());
        let after = crate::clock::epoch_nanos();
        let got = promised.lock().clone();
        assert!(
            !got.is_empty() && got.iter().all(|e| (before..=after).contains(e)),
            "{got:?} not in {before}..={after}"
        );
    }

    /// Why: a producer sends to its stream's first node until an ack says another node took
    /// the batch (it is down, or the stream moved off it): it keeps that node while the acks
    /// name it, and asks again where the stream is once one does not.
    #[tokio::test]
    async fn a_producer_keeps_its_node_until_an_ack_says_the_stream_is_elsewhere() {
        use crate::proto::{Ack, AckStatus, Frame, Member};
        use std::sync::atomic::{AtomicU32, Ordering};
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        // (the nodes each ack says hold the batch: node 0, this one, at first)
        let (holders, asked) = (Arc::new(AtomicU32::new(1)), Arc::new(AtomicU32::new(0)));
        let (h, a) = (holders.clone(), asked.clone());
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let (h, a) = (h.clone(), a.clone());
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        let out = match f.kind {
                            Kind::Hello => Frame::new(
                                Kind::Hello,
                                f.req_id,
                                crate::proto::PEER_PROTOCOL.to_le_bytes().to_vec().into(),
                            ),
                            Kind::Control => {
                                a.fetch_add(1, Ordering::SeqCst);
                                let m = Member {
                                    id: 0,
                                    domain: String::new(),
                                    addr: String::new(),
                                };
                                let r = ControlResp::Nodes {
                                    nodes: vec![m],
                                    dedup: None,
                                };
                                let body = serde_json::to_vec(&r).unwrap();
                                Frame::new(Kind::ControlResp, f.req_id, body.into())
                            }
                            _ => {
                                let (_, batch) = proto::decode_append(f.body).unwrap();
                                let ack = Ack {
                                    status: AckStatus::Ok,
                                    copies: 1,
                                    nodes: h.load(Ordering::SeqCst),
                                    crc: proto::ack_crc(proto::batch_ident(&batch)),
                                };
                                Frame::new(Kind::Ack, f.req_id, ack.encode())
                            }
                        };
                        let mut b = bytes::BytesMut::new();
                        out.encode_into(&mut b);
                        if c.write_all(&b).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        let mut c = Client::connect(&[addr.as_str()], "tok").unwrap();
        c.set_append_window(0).unwrap();
        let mut p = c.producer("s", "w");
        for i in 0..3 {
            p.send(i, b"", b"x");
            p.sync().await.unwrap();
        }
        assert_eq!(
            asked.load(Ordering::SeqCst),
            1,
            "asked once while the acks name it"
        );
        holders.store(2, Ordering::SeqCst);
        for i in 3..5 {
            p.send(i, b"", b"x");
            p.sync().await.unwrap();
        }
        assert_eq!(
            asked.load(Ordering::SeqCst),
            2,
            "asked again once one did not"
        );
    }

    /// Why: an acked batch is on two of its stream's nodes (`Client::end` reads n - 2 + 1 of
    /// them). A producer of a client given one node of many asked for one copy, as for a
    /// cluster of one: it asks for as many as the stream's nodes say, two at most.
    #[tokio::test]
    async fn a_producer_given_one_node_asks_two_copies_of_a_stream_on_two() {
        use crate::proto::{Frame, Member};
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        let asked = Arc::new(parking_lot::Mutex::new(vec![]));
        let a = asked.clone();
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let a = a.clone();
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        let out = match f.kind {
                            Kind::Hello => Frame::new(
                                Kind::Hello,
                                f.req_id,
                                crate::proto::PEER_PROTOCOL.to_le_bytes().to_vec().into(),
                            ),
                            // (the copies asked are read; the append is never answered)
                            Kind::Append => {
                                a.lock()
                                    .push(crate::proto::decode_append(f.body).unwrap().0);
                                continue;
                            }
                            _ => {
                                let member = |id, addr: &str| Member {
                                    id,
                                    domain: String::new(),
                                    addr: addr.into(),
                                };
                                let nodes = vec![member(0, ""), member(1, "tcp://127.0.0.1:1")];
                                let body =
                                    serde_json::to_vec(&ControlResp::Nodes { nodes, dedup: None });
                                Frame::new(Kind::ControlResp, f.req_id, body.unwrap().into())
                            }
                        };
                        let mut b = bytes::BytesMut::new();
                        out.encode_into(&mut b);
                        if c.write_all(&b).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        let mut client = Client::connect(&[addr.as_str()], "tok").unwrap();
        client
            .set_append_deadline(std::time::Duration::from_millis(300))
            .unwrap();
        let mut p = client.producer("s", "w");
        p.send(0, b"id", b"x");
        assert!(p.sync().await.is_err());
        let asked = asked.lock().clone();
        assert!(
            !asked.is_empty() && asked.iter().all(|&c| c == 2),
            "{asked:?}"
        );
    }

    /// What a consumer in `mode` yields of what `p` buffered, read as one batch of its log.
    #[cfg(feature = "agents")]
    fn read_back(p: &Producer, mode: fn(&mut Consumer)) -> (Vec<Event>, Option<u64>) {
        let evs: Vec<(u64, &[u8], &[u8])> = (p.events.iter())
            .map(|(t, k, v)| (*t, &k[..], &v[..]))
            .collect();
        let b = Batch::encode_keyed(&p.log, p.next_seq, &evs).unwrap();
        let mut body = (b.len() as u32).to_le_bytes().to_vec();
        body.extend_from_slice(&b);
        let mut c = p.client.consumer_at("s", Default::default());
        mode(&mut c);
        let got = c.take(body.into(), None).unwrap().unwrap();
        assert!(c.refused.is_none());
        (got, c.cursor().get(&p.log).copied())
    }

    /// Why: an event a chunked reader cannot read (one without its chunk tag) is said, never
    /// passed over: `take_refused` hands it, once, to a reader that passes events on with its
    /// position (the HTTP door), which must say it rather than a position past it.
    #[test]
    fn an_event_a_reader_cannot_read_is_said_once() {
        let client = Client::connect(&["tcp://127.0.0.1:1"], "tok").unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(1, b"")]).unwrap();
        let mut body = (b.len() as u32).to_le_bytes().to_vec();
        body.extend_from_slice(&b);
        let mut c = client.consumer_at("s", Default::default());
        c.set_chunked(true);
        c.take(body.into(), None).unwrap();
        let e = c.take_refused().expect("said");
        assert!(format!("{e}").contains("without a chunk tag"), "{e}");
        assert!(c.take_refused().is_none());
    }

    /// Why: an owned stream holds its events raw, whoever wrote it (the SDK's `Owner`, the
    /// HTTP door's), so a consumer reads an owner's log raw whatever it reads other logs as:
    /// an extents reader (the HTTP door's) or a chunked one would refuse every owner event,
    /// or hand back its bytes cut. Its position goes past what it read.
    #[test]
    fn a_consumer_reads_an_owner_s_log_raw_whatever_it_reads_other_logs_as() {
        let client = Client::connect(&["tcp://127.0.0.1:1"], "tok").unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: crate::proto::OWNER.into(),
            epoch: 7,
        };
        let b = Batch::encode(&log, 3, &[(1, b"raw"), (2, b"\x01also raw")]).unwrap();
        let mut body = (b.len() as u32).to_le_bytes().to_vec();
        body.extend_from_slice(&b);
        let mut modes: Vec<fn(&mut Consumer)> = vec![];
        modes.push(|c| c.set_chunked(true));
        #[cfg(feature = "agents")]
        modes.push(|c| c.set_extents(true));
        for mode in modes {
            let mut c = client.consumer_at("s", Default::default());
            mode(&mut c);
            let got = c.take(body.clone().into(), None).unwrap().unwrap();
            assert!(c.refused.is_none(), "{:?}", c.refused);
            let got: Vec<_> = got.iter().map(|e| (e.seq, &e.payload[..])).collect();
            assert_eq!(got, [(3, &b"raw"[..]), (4, b"\x01also raw")]);
            assert_eq!(c.cursor().get(&log), Some(&5));
        }
    }

    /// Why: an appendable message is what a producer of an LLM's answer sends as it is
    /// written: a reader of whole events gets it once, whole, at its commit, and nothing of
    /// one aborted; a reader of deltas gets each part as it was appended (a part over a chunk
    /// cut, and put back), with its message's sequence and how it ended.
    #[cfg(feature = "agents")]
    #[test]
    fn an_appendable_message_reads_back_whole_or_as_its_deltas() {
        let client = Client::connect(&["tcp://127.0.0.1:1"], "tok").unwrap();
        let mut p = client.producer("s", "w");
        p.set_chunked(true);
        let big = vec![7u8; CHUNK_BYTES + 3];
        p.begin(1, b"Hel");
        p.append(2, b"lo, ");
        p.append(3, &big);
        p.commit(4, b"world");
        p.send(5, &[], b"an event");
        p.begin(6, b"never mind");
        p.abort(7);
        let start = p.position().1;
        p.begin(8, b"still writing");
        assert!(p.refused.is_none());
        let (whole, at) = read_back(&p, |c| c.set_chunked(true));
        assert_eq!(
            at,
            Some(start),
            "a resumed reader starts at the open message"
        );
        let payloads: Vec<Vec<u8>> = whole.iter().map(|e| e.payload.to_vec()).collect();
        let message = [&b"Hello, "[..], &big, b"world"].concat();
        assert_eq!(payloads, [message.clone(), b"an event".to_vec()]);
        assert_eq!((whole[0].seq, whole[0].event_time_us), (0, 1));
        let (mut deltas, at) = read_back(&p, |c| c.set_deltas(true));
        assert_eq!(at, Some(start));
        assert_eq!(
            deltas.pop().map(|e| (e.seq, e.payload.to_vec())),
            Some((start, b"\x01still writing".to_vec()))
        );
        let (mut shown, mut ends) = (std::collections::BTreeMap::<u64, Vec<u8>>::new(), vec![]);
        for e in &deltas {
            shown
                .entry(e.seq)
                .or_default()
                .extend_from_slice(&e.payload[1..]);
            if e.payload[0] != chunks::FIRST && e.payload[0] != chunks::MIDDLE {
                ends.push((e.seq, e.payload[0]));
            }
        }
        let seqs: Vec<u64> = shown.keys().copied().collect();
        assert_eq!(shown[&0], message);
        assert_eq!(&shown[&seqs[1]], b"an event");
        assert_eq!(&shown[&seqs[2]], b"never mind");
        let ended = [
            (0, chunks::LAST),
            (seqs[1], chunks::WHOLE),
            (seqs[2], chunks::ABORT),
        ];
        assert_eq!(ends, ended);
    }

    /// Why: one message is open at a time in a writer log, and nothing else goes while it is
    /// (an event between its parts would end it for every reader); a part with no message
    /// open, or on a producer whose streams are not chunked or are extents, would be read as
    /// something it is not. Each is refused, and the next `flush` says so.
    #[cfg(feature = "agents")]
    #[tokio::test]
    async fn a_part_out_of_place_is_refused_and_nothing_of_it_is_sent() {
        let client = Client::connect(&["tcp://127.0.0.1:1"], "tok").unwrap();
        let fresh = |chunked: bool| {
            let mut p = client.producer("s", "w");
            p.set_chunked(chunked);
            p
        };
        type Misuse = (&'static str, fn(&mut Producer));
        let misuse: [Misuse; 8] = [
            ("not chunked", |p| p.set_chunked(false)),
            ("extents", |p| p.set_extents(Some(Default::default()))),
            ("append, none open", |p| p.append(0, b"x")),
            ("commit, none open", |p| p.commit(0, b"x")),
            ("abort, none open", |p| p.abort(0)),
            ("begin twice", |p| p.begin(0, b"x")),
            ("send while open", |p| p.send(0, &[], b"x")),
            ("put while open", |p| p.put(0, b"k", b"x")),
        ];
        for (i, (what, before)) in misuse.into_iter().enumerate() {
            let mut p = fresh(true);
            if i >= 5 {
                p.begin(0, b"open");
            }
            let held = p.events.len();
            before(&mut p);
            if i < 2 {
                p.begin(0, b"x");
            }
            assert_eq!(p.events.len(), held, "{what}: nothing more buffered");
            let e = p.flush().await.expect_err(what).to_string();
            assert!(e.contains("was not sent"), "{what}: {e}");
        }
    }

    fn log(w: u8, epoch: u64) -> LogId {
        LogId {
            stream: "s".into(),
            writer: format!("w{w}"),
            epoch,
        }
    }

    /// What the fold's property found (it failed first): (NameUnread) the cursor names epoch 3
    /// of w1 only, read to its end; a node holds epoch 1 of it, one batch, and fences below 4.
    /// The mark at 3 must not pass over epoch 1, which the cursor reads from its start.
    #[test]
    fn a_fold_names_an_older_epoch_it_never_read_at_its_start() {
        let mut c: Cursor = [(log(1, 3), 0)].into();
        let node: Ends = ([(log(1, 1), (0, 1))].into(), [("w1".to_string(), 4)].into());
        fold(&mut c, "s", &[node]);
        assert_eq!(c, Cursor::from([(log(1, 1), 0), (log(1, 3), FOLDED)]));
    }

    /// A node over TCP for one stream it alone holds: `gone` writer logs (`pod-<n>`, epoch 1)
    /// retention took to 1, `live` ones (`live-<n>`) it holds to 1, and one batch of `pod-new`
    /// holding "after". What it counts: the rounds of `Control::Ends` asked, and the cursors
    /// reads came with.
    async fn fake_node(
        gone: usize,
        live: usize,
    ) -> (
        String,
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<parking_lot::Mutex<Vec<proto::WireCursor>>>,
    ) {
        use crate::proto::{Frame, Member};
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        let ends = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let reads = Arc::new(parking_lot::Mutex::new(vec![]));
        let (e, r) = (ends.clone(), reads.clone());
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let (e, r) = (e.clone(), r.clone());
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        let resp =
                            |body: Vec<u8>| Frame::new(Kind::ControlResp, f.req_id, body.into());
                        let json = |r: ControlResp| resp(serde_json::to_vec(&r).unwrap());
                        let out = match f.kind {
                            Kind::Hello => Frame::new(
                                Kind::Hello,
                                f.req_id,
                                crate::proto::PEER_PROTOCOL.to_le_bytes().to_vec().into(),
                            ),
                            _ => match serde_json::from_slice::<Control>(&f.body).unwrap() {
                                Control::Nodes { .. } => {
                                    let m = Member {
                                        id: 0,
                                        domain: String::new(),
                                        addr: String::new(),
                                    };
                                    json(ControlResp::Nodes {
                                        nodes: vec![m],
                                        dedup: None,
                                    })
                                }
                                Control::Ends { .. } => {
                                    e.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                                    let ends = (0..gone)
                                        .map(|i| (format!("pod-{i}"), 1, 1, 1))
                                        .chain((0..live).map(|i| (format!("live-{i}"), 1, 0, 1)))
                                        .collect();
                                    json(ControlResp::Ends {
                                        ends,
                                        newest: vec![],
                                    })
                                }
                                Control::ReadCursor { cursor, .. } => {
                                    let first = r.lock().is_empty();
                                    r.lock().push(cursor);
                                    let mut body = vec![];
                                    if first {
                                        let log = LogId {
                                            stream: "s".into(),
                                            writer: "pod-new".into(),
                                            epoch: 1,
                                        };
                                        let b = Batch::encode_keyed(&log, 0, &[(0, b"", b"after")])
                                            .unwrap();
                                        body.extend((b.len() as u32).to_le_bytes());
                                        body.extend_from_slice(&b);
                                    }
                                    Frame::new(Kind::Batches, f.req_id, body.into())
                                }
                                other => panic!("{other:?}"),
                            },
                        };
                        let mut b = bytes::BytesMut::new();
                        out.encode_into(&mut b);
                        if c.write_all(&b).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        (addr, ends, reads)
    }

    /// Why: `poll` forgets what retention took before it reads (`poll_batches`): a round of
    /// `Ends` per node and one more (`Client::rounds`), and no more, then the read, with a
    /// cursor that names none of it, and its events. A reader that forgot nothing was stuck
    /// at the cap; one that asked rounds for ever never read.
    #[tokio::test]
    async fn a_poll_forgets_what_retention_took_by_a_round_per_node_and_one_then_reads() {
        let n = FOLD_AT;
        let (addr, ends, reads) = fake_node(n, 0).await;
        let client = Client::connect(&[addr.as_str()], "tok").unwrap();
        let named: Cursor = (0..n)
            .map(|i| {
                (
                    LogId {
                        stream: "s".into(),
                        writer: format!("pod-{i}"),
                        epoch: 1,
                    },
                    1,
                )
            })
            .collect();
        let mut c = client.consumer_at("s", named);
        let poll = tokio::time::timeout(std::time::Duration::from_secs(20), c.poll(1 << 20));
        let evs = poll.await.expect("a poll that ends").unwrap();
        assert_eq!(
            evs.iter().map(|e| &e.payload[..]).collect::<Vec<_>>(),
            [b"after"]
        );
        assert_eq!(
            ends.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "rounds of one node"
        );
        let first = reads.lock()[0].clone();
        assert!(first.is_empty(), "the read named {} logs", first.len());
        assert_eq!(
            c.cursor().keys().map(|l| &l.writer[..]).collect::<Vec<_>>(),
            ["pod-new"]
        );
    }

    /// Why: a node refuses a read whose cursor names more than `MAX_CURSOR_LOGS` writer logs,
    /// and a reader's cursor stays over that while retention has not taken enough of them on
    /// every node (more writers live than the cap, a node behind or down: the cursor-writers
    /// scenario's "a cursor names at most 4096 writer logs: 4160"). Such a read is never sent
    /// (the CursorBound model in crates/models/src/cursor.rs, Hold): the poll gets nothing till a fold takes it under.
    #[tokio::test]
    async fn a_cursor_over_the_cap_is_held_not_sent() {
        let max = crate::proto::MAX_CURSOR_LOGS;
        for n in [max + 1, max] {
            let (addr, _, reads) = fake_node(0, n).await;
            let client = Client::connect(&[addr.as_str()], "tok").unwrap();
            let named: Cursor = (0..n)
                .map(|i| {
                    let log = LogId {
                        stream: "s".into(),
                        writer: format!("live-{i}"),
                        epoch: 1,
                    };
                    (log, 1)
                })
                .collect();
            let mut c = client.consumer_at("s", named);
            let poll = tokio::time::timeout(std::time::Duration::from_secs(20), c.poll(1 << 20));
            poll.await.expect("a poll that ends").unwrap();
            let sent: Vec<usize> = reads.lock().iter().map(|r| r.len()).collect();
            if n > max {
                assert!(sent.is_empty(), "reads sent with cursors of {sent:?} logs");
                assert_eq!(
                    c.cursor().len(),
                    n,
                    "nothing forgotten that retention did not take"
                );
            } else {
                assert!(!sent.is_empty(), "a cursor at the cap is sent");
                assert!(sent.iter().all(|&l| l <= max), "{sent:?}");
            }
        }
    }

    /// Why: a writer that never comes back (a pod renamed on every rollout) is never fenced,
    /// so its log stayed named for good and the cursor passed the cap. Once
    /// retention took all of it on every node, by a round of answers per node and one more in
    /// a row (the CursorBound model in crates/models/src/cursor.rs, Forget), it is dropped; a node that never held it
    /// (a node down while the writer wrote) holds nothing of it, and is no reason to keep it.
    /// On one node's word, or fewer rounds, or a batch still held, it is not.
    #[test]
    fn a_log_retention_took_everywhere_is_forgotten_by_a_round_per_node_and_one() {
        let node =
            |t, e| -> Ends { ([(log(1, 1), (t, e))].into(), [("w1".to_string(), 1)].into()) };
        let none: Ends = Default::default();
        let c: Cursor = [(log(1, 1), 3)].into();
        let round = vec![node(3, 3), none.clone()];
        let mut f = c.clone();
        forget(&mut f, &[round.clone(), round.clone(), round.clone()]);
        assert!(f.is_empty(), "{f:?}");
        // no node's answer says nothing is gone
        assert!(gone(&c, &[]).is_empty());
        for rounds in [
            vec![round.clone(), round.clone()],
            vec![round.clone(), vec![node(3, 3), node(2, 3)], round.clone()],
            vec![round.clone(), round.clone(), vec![node(3, 3)]],
        ] {
            let mut f = c.clone();
            forget(&mut f, &rounds);
            assert_eq!(f, c, "{rounds:?}");
        }
        // under the writer's mark the fold has it, not this
        let marked: Cursor = [(log(1, 1), 3), (log(1, 2), FOLDED)].into();
        let mut f = marked.clone();
        forget(&mut f, &[vec![node(3, 3)], vec![node(3, 3)]]);
        assert_eq!(f, marked);
    }

    /// Why: every poll of a reader asks which of its cursor's logs are gone, once per round. A
    /// position names up to `MAX_CURSOR_LOGS` logs, all of one writer after a rollout that
    /// kept its name, and `gone` looked for the writer's mark from each log over every later
    /// one: a first poll from such a position took seconds (the gateway's tail from a
    /// 4,096-log position, 6.5-7.6 s under CI's coverage build). Measured as growth, not
    /// against a clock: 32 times the logs take about 40 times as long (n log n), and took
    /// about 1,000. The bound, 180 (32^1.5), leaves room for a loaded machine, which
    /// preempts the long run more often than the short one.
    #[test]
    fn asking_what_is_gone_of_a_long_cursor_is_not_quadratic() {
        let ask = |n: u64| {
            let c: Cursor = (0..n).map(|e| (log(0, e), 0)).collect();
            let all: Ends = (
                c.keys().map(|l| (l.clone(), (1, 1))).collect(),
                BTreeMap::new(),
            );
            let t = crate::clock::now();
            assert_eq!(gone(&c, &[all.clone(), all]).len() as u64, n);
            crate::clock::now() - t
        };
        // the fastest of three: a pause of the machine is not the code's
        let fastest = |n| ask(n).min(ask(n)).min(ask(n));
        let (small, large) = (fastest(128), fastest(4096));
        assert!(
            large < 180 * small,
            "{small:?} for 128 logs, {large:?} for 4,096"
        );
    }

    proptest! {
        /// Why: an unnamed log is read from each node's trim on, so a forget must drop only a
        /// log, above its writer's mark, that every round says every node trimmed to its end
        /// (ForgetAll, ForgetTaken), by more rounds than nodes (Rounds), change nothing else,
        /// and drop every such log.
        #[test]
        fn a_forget_drops_exactly_what_every_round_says_retention_took(
            named in prop::collection::btree_map((0u8..2, 1u64..5), prop_oneof![0u64..4, Just(FOLDED)], 0..8),
            nodes in 1usize..4,
            rounds in prop::collection::vec(
                prop::collection::vec(
                    prop::collection::btree_map((0u8..2, 1u64..5), (0u64..5, 0u64..5), 0..8),
                    3,
                ),
                0..6,
            ),
        ) {
            let old: Cursor = named.iter().map(|(&(w, e), &s)| (log(w, e), s)).collect();
            let rounds: Vec<Vec<Ends>> = (rounds.iter())
                .map(|r| {
                    (r[..nodes].iter())
                        .map(|m| (m.iter().map(|(&(w, e), &(t, s))| (log(w, e), (t.min(s), s))).collect(), BTreeMap::new()))
                        .collect()
                })
                .collect();
            let mut new = old.clone();
            forget(&mut new, &rounds);
            let mark = |w: &str| old.iter().filter(|x| x.0.writer == w && *x.1 == FOLDED).map(|x| x.0.epoch).max();
            let took = |a: &[Ends], l: &LogId| a.iter().all(|n| n.0.get(l).is_none_or(|&(t, e)| t >= e));
            for (l, &at) in &old {
                let want = at != FOLDED
                    && mark(&l.writer).is_none_or(|m| l.epoch > m)
                    && rounds.len() > nodes
                    && rounds.iter().all(|r| r.len() == nodes)
                    && rounds.iter().all(|r| took(r, l));
                prop_assert_eq!(!new.contains_key(l), want, "{:?} at {}", l, at);
                if !want {
                    prop_assert_eq!(new.get(l), Some(&at));
                }
            }
            prop_assert!(new.keys().all(|l| old.contains_key(l)));
        }
    }

    proptest! {
        /// Why: a fold drops what a cursor says of a writer's older epochs (the
        /// CursorBound model, Fold), so it must change where the cursor reads a log only to
        /// "nowhere", and only for an epoch below the one every node fences below (one node's
        /// word, and the others take the older epoch's batch), that the cursor stood at the end
        /// of on every node (one node's end, and an acknowledged batch on the others is passed
        /// over). And it must fold what it may: of a writer it folded, nothing it names under
        /// its mark is at its end, and the old mark is gone. A log retention took to its end
        /// on every node is at its end (TrimDone): named, it would never move.
        #[test]
        fn a_fold_reads_on_from_where_the_cursor_stood_but_epochs_read_to_their_end_everywhere(
            named in prop::collection::btree_map((0u8..2, 1u64..7), prop_oneof![0u64..4, Just(FOLDED)], 0..8),
            nodes in prop::collection::vec((
                prop::collection::btree_map((0u8..2, 1u64..7), (0u64..4, 0u64..4), 0..8),
                prop::collection::btree_map(0u8..3, 0u64..8, 0..3),
            ), 0..4),
        ) {
            let old: Cursor = named.iter().map(|(&(w, e), &s)| (log(w, e), s)).collect();
            let answers: Vec<Ends> = (nodes.iter())
                .map(|(ends, newest)| {
                    let ends = ends.iter().map(|(&(w, e), &(t, s))| (log(w, e), (t.min(s), s))).collect();
                    (ends, newest.iter().map(|(&w, &e)| (format!("w{w}"), e)).collect())
                })
                .collect();
            let mut new = old.clone();
            fold(&mut new, "s", &answers);
            let fence = |w: &str| (answers.iter().map(|a| a.1.get(w).copied().unwrap_or(0)).min())
                .filter(|_| !answers.is_empty())
                .unwrap_or(0);
            // at its end on every node, from `at`
            let past = |l: &LogId, at: u64| answers.iter().all(|a| a.0.get(l).is_none_or(|&(t, e)| at.max(t) >= e));
            for w in 0..2u8 {
                for e in 0..8 {
                    let l = log(w, e);
                    let (was, is) = (position(&old, &l).unwrap_or(0), position(&new, &l).unwrap_or(0));
                    if was != is {
                        prop_assert_eq!(is, FOLDED, "{:?}: {} to {}", l, was, is);
                        prop_assert!(e < fence(&l.writer), "{:?} is not fenced on every node", l);
                        prop_assert!(was == FOLDED || past(&l, was), "{:?} at {}: not at its end", l, was);
                    }
                }
                let of = |c: &Cursor| c.iter().filter(|x| x.0.writer == format!("w{w}")).map(|(l, &s)| (l.epoch, s)).collect::<Vec<_>>();
                let marks = |c: &Cursor| of(c).into_iter().filter(|x| x.1 == FOLDED).map(|x| x.0).collect::<Vec<_>>();
                if of(&new) != of(&old) {
                    let (was, is) = (marks(&old), marks(&new));
                    prop_assert!(!is.is_empty() && is.len() <= was.len().max(1), "{:?} to {:?}", was, is);
                    let mark = is.iter().copied().filter(|&e| e < fence(&format!("w{w}"))).max();
                    for (e, s) in of(&new).into_iter().filter(|x| Some(x.0) < mark) {
                        prop_assert!(!past(&log(w, e), s), "w{} epoch {} at its end, still named", w, e);
                    }
                }
            }
        }

        /// Why: a cursor over what a node takes is refused every read, and grows no more, so a
        /// fold tried again only once it is longer was never tried again (one node down at the
        /// fold near the cap, a group's cursor over it): near the cap a fold is tried before
        /// every read, at most once a second, and below it once the cursor is longer. A cursor
        /// up to half the cap costs no fold request until it is longer, and is never held back;
        /// a read carries at most a quarter of the cap more logs than the last fold left; and a
        /// fold a node held up is tried again sooner than one every node answered.
        #[test]
        fn a_fold_is_tried_again_near_and_over_the_cap(len in 0usize..10_000, folded: bool) {
            use crate::proto::MAX_CURSOR_LOGS;
            let now = crate::clock::now();
            let (at, after) = next_fold(len, folded, now);
            prop_assert!(at < MAX_CURSOR_LOGS, "past the cap: {}", at);
            prop_assert!(at <= len + MAX_CURSOR_LOGS / 4, "{} logs from {} before a fold", at, len);
            if len <= MAX_CURSOR_LOGS / 2 {
                prop_assert!(at > len && after == now, "{} from {}", at, len);
            }
            if len >= FOLD_NEAR {
                prop_assert!(at <= len && after == now + FOLD_RETRY);
            } else {
                prop_assert!(at > len && after == now);
            }
            if len < MAX_CURSOR_LOGS / 2 {
                let (held, _) = next_fold(len, false, now);
                let (answered, _) = next_fold(len, true, now);
                prop_assert!(held < answered, "a node down: {}, every node: {}", held, answered);
            }
        }

        /// Why: with a dedup window a producer sends to the stream's first node, so a stream's
        /// producers meet one dedup index; without one, writer logs spread over the stream's
        /// nodes by a hash of (stream, writer), the Go SDK's, so one node does not take every
        /// append (market-data benchmark #4: one node took them all). Either way the append
        /// costs no hop, it must notice when its home no longer takes its appends (the node
        /// is down, or the stream moved off it), and nodes that do not say where a stream is
        /// must be written to as before.
        #[test]
        fn a_producer_s_home_is_its_writer_s_node_of_the_stream_until_another_takes_its_appends(
            its in prop::collection::vec((0usize..8, 0u32..32), 0..4), hashed in 0usize..8,
            answered in 0usize..8, holders: u32, says: bool, dedup: bool, writer in "[a-z0-9-]{1,8}",
        ) {
            let says_its = if says { Ok(its.clone()) } else { Err(anyhow::anyhow!("old")) };
            let to = home(says_its, hashed, (!dedup).then_some(("md.quotes", writer.as_str())));
            match its.first().filter(|_| says) {
                Some(first) if dedup || its.len() == 1 => prop_assert_eq!(to, *first),
                Some(_) => {
                    let key = format!("md.quotes\0{writer}");
                    let i = xxhash_rust::xxh3::xxh3_64(key.as_bytes()) % its.len() as u64;
                    prop_assert_eq!(to, its[i as usize]);
                }
                None => prop_assert_eq!(to, (hashed, u32::MAX)),
            }
            let elsewhere = answered != to.0;
            let not_a_holder = to.1 < 32 && holders >> to.1 & 1 == 0;
            prop_assert_eq!(moved(to, answered, holders), elsewhere || not_a_holder);
        }

        /// Why: the Go and Rust SDKs spread a stream's writers over its nodes by one hash, so
        /// a writer lands on the same node whichever SDK it uses: xxh3 of "stream\0writer",
        /// as `github.com/zeebo/xxh3`'s `HashString` gives it (8960444985744236579 there).
        #[test]
        fn writers_spread_by_the_go_sdk_s_hash(_x in 0..1u8) {
            prop_assert_eq!(xxhash_rust::xxh3::xxh3_64(b"md.quotes\0shard-3"), 8960444985744236579);
        }

        /// Why: an append and its twins go to the stream's nodes, from the producer's home
        /// (`home`: its writer's node of the stream without dedup), then in the stream's
        /// order: the first attempt is the home, or a spread writer's appends all land on the
        /// first node, and every ack from there says its home moved. A twin at a node that does
        /// not hold the stream is passed on. Nodes that do not say where a stream is are all
        /// tried, from the hashed one, as before.
        #[test]
        fn an_append_is_hedged_among_the_stream_s_nodes_from_its_home_or_all_if_none_say(
            its in prop::collection::btree_set(0usize..8, 0..4), n in 1usize..8, start in 0usize..8,
        ) {
            let its: Vec<(usize, u32)> = its.into_iter().filter(|&i| i < n).map(|i| (i, i as u32)).collect();
            let order = tries(&its, start % n, n);
            let want: Vec<usize> = match its.iter().position(|m| m.0 == start % n) {
                _ if its.is_empty() => (0..n).map(|i| (start % n + i) % n).collect(),
                Some(at) => its[at..].iter().chain(&its[..at]).map(|m| m.0).collect(),
                None => its.iter().map(|m| m.0).collect(),
            };
            prop_assert_eq!(order.to_vec(), want);
        }

        /// Why: a reader is caught up only when none of the stream's nodes has more, so it
        /// must ask each of them once, and the one it last read from first (it has the next
        /// batch more often than not); nodes that do not say are all asked, as before.
        #[test]
        fn a_reader_asks_each_of_the_stream_s_nodes_once_from_the_one_it_last_read(
            its in prop::collection::btree_set(0usize..8, 0..5), n in 1usize..8, last in 0usize..8, says: bool,
        ) {
            let its: Vec<(usize, u32)> = its.into_iter().map(|i| (i, i as u32)).collect();
            let got = readers(if says { Ok(its.clone()) } else { Err(anyhow::anyhow!("old")) }, n, last);
            let want: Vec<usize> = if says { its.iter().map(|n| n.0).collect() } else { (0..n).collect() };
            let mut sorted = got.clone();
            sorted.sort();
            prop_assert_eq!(&sorted, &want);
            if want.contains(&last) {
                prop_assert_eq!(got[0], last);
            } else {
                prop_assert_eq!(&got, &want);
            }
        }
    }
}

/// Whether a consumer's read waits, rule `known` (crates/models/src/dedup_read.rs): it keeps a
/// dedup window (`dedup_cap > 0`), knows none yet, and no node answered whether the stream keeps
/// one. Read without it, a copy the window would skip is delivered.
fn waits_for_window(answered: bool, knows: bool, dedup_cap: u64) -> bool {
    !answered && !knows && dedup_cap > 0
}

#[cfg(test)]
mod props_seen {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: a consumer skips a later copy of an id by this window: it lets an id
        /// through once while it holds it, again once the window is past, and at its cap the
        /// oldest quarter goes first. Against a reference that keeps the ids in order.
        #[test]
        fn the_window_lets_an_id_through_once_while_it_holds_it(
            // (a step of `None`: exactly the window, where an id is let through again)
            ops in proptest::collection::vec((0u8..6, proptest::option::of(0u64..1500)), 1..80),
            window_ms in 1u64..2000,
            cap in 1u64..8,
        ) {
            let mut seen = Seen::new(window_ms, cap);
            let mut t = 0u64;
            let mut kept: Vec<(u8, u64)> = vec![];
            let (mut skipped, mut overflowed) = (0, 0);
            for (k, dt) in ops {
                t += dt.unwrap_or(window_ms);
                kept.retain(|&(_, at)| t - at < window_ms);
                let fresh = !kept.iter().any(|&(x, _)| x == k);
                if fresh {
                    kept.push((k, t));
                    if kept.len() as u64 > cap {
                        let n = (kept.len() / 4).max(1);
                        kept.drain(..n);
                        overflowed += n as u64;
                    }
                } else {
                    skipped += 1;
                }
                prop_assert_eq!(seen.admit(&[k], t), fresh);
            }
            prop_assert_eq!((seen.skipped, seen.overflowed), (skipped, overflowed));
        }
    }
}

#[cfg(test)]
mod model_rebuild {
    use super::*;
    use crate::proto::{Frame, Member};
    use tokio::io::AsyncWriteExt;

    /// What the scripted node answers a read of the stream (`ReadCursor`).
    #[derive(Clone, Copy)]
    enum Read {
        /// the batches past the cursor, a copy of "x" by "a" at 0 and one by "b" at 0
        Batches,
        /// a length past the answer's end
        Truncated,
        /// bytes that are no batch
        Garbage,
        /// the connection closed, no answer
        Gone,
        /// nothing to the read back (a's copy set back), though the node said it holds it;
        /// the later copies to a read past it
        Empty,
        /// as `Batches`, but its log's end says it lacks "a"'s copy (not yet repaired)
        Lacks,
        /// as `Batches`, but "a"'s copy is older than the window (it began past it)
        Old,
        /// "a"'s batch at 1 holds x and then z, the cursor between them (at 2): `resumed_at(2)`
        Straddles,
        /// as `Batches`, by a node that says when it took each (`TIMED_AT`, 1 s apart): a's
        /// copy two hours ago, so a cursor past it lags by more than the window
        Timed,
        /// an answer with times that says five and holds none
        TimedTorn,
        /// as `Timed`, but each batch's time 0: none known (a pack's)
        TimedZero,
        /// a read answered by a kind that is no read's
        Unexpected,
    }

    /// When the timed node took "a"'s copy (ms), "b"'s a second later, "c"'s y a second after.
    fn timed_at(w: &str) -> u64 {
        let t0 = crate::clock::system_now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
            - 7_200_000;
        t0 + match w {
            "a" => 0,
            "b" => 1_000,
            _ => 2_000,
        }
    }

    fn keyed(writer: &str, key: &[u8]) -> Bytes {
        let log = LogId {
            stream: "s".into(),
            writer: writer.into(),
            epoch: 1,
        };
        Batch::encode_keyed(&log, 0, &[(1, key, b"p")]).unwrap()
    }

    /// "a"'s batch at 1: x, then z.
    fn straddling() -> Bytes {
        let log = LogId {
            stream: "s".into(),
            writer: "a".into(),
            epoch: 1,
        };
        Batch::encode_keyed(&log, 1, &[(1, b"x", b"p"), (1, b"z", b"p")]).unwrap()
    }

    /// One node holding "a"'s copy of x then "b"'s (both at seq 0) and "c"'s y: its dedup window
    /// is (60 s, `cap`); a read past the start answers as `read` says, a read of a cursor past
    /// "a" and "b" answers nothing. `back`: whether it says where the window began.
    async fn node(cap: u64, read: Read, back: bool) -> String {
        node_also(cap, read, back, None).await
    }

    /// `node`, whose list of the stream's nodes has `also` after it.
    async fn node_also(cap: u64, read: Read, back: bool, also: Option<String>) -> String {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let also = also.clone();
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        let json = |r: ControlResp| {
                            let body = serde_json::to_vec(&r).unwrap();
                            Frame::new(Kind::ControlResp, f.req_id, body.into())
                        };
                        let batches = |bs: &[Bytes]| {
                            let mut out = vec![];
                            for b in bs {
                                out.extend((b.len() as u32).to_le_bytes());
                                out.extend_from_slice(b);
                            }
                            Frame::new(Kind::Batches, f.req_id, out.into())
                        };
                        let out = match f.kind {
                            Kind::Hello => Frame::new(
                                Kind::Hello,
                                f.req_id,
                                crate::proto::PEER_PROTOCOL.to_le_bytes().to_vec().into(),
                            ),
                            _ => match serde_json::from_slice::<Control>(&f.body).unwrap() {
                                Control::Nodes { .. } => {
                                    let m = |id, addr: &str| Member {
                                        id,
                                        domain: String::new(),
                                        addr: addr.into(),
                                    };
                                    let others = also.iter().map(|a| m(1, a));
                                    json(ControlResp::Nodes {
                                        nodes: std::iter::once(m(0, "")).chain(others).collect(),
                                        dedup: Some((60_000, cap)),
                                    })
                                }
                                Control::CursorAt { time_ms, .. } => {
                                    let at = |w: &str, s| (w.to_string(), 1, s);
                                    match (time_ms == u64::MAX, back) {
                                        (true, _) if matches!(read, Read::Lacks) => {
                                            json(ControlResp::Cursor {
                                                order: vec![],
                                                cursor: Some(vec![at("b", 1), at("c", 1)]),
                                                generation: 0,
                                            })
                                        }
                                        (true, _) if matches!(read, Read::Straddles) => {
                                            json(ControlResp::Cursor {
                                                order: vec![],
                                                cursor: Some(vec![
                                                    at("a", 3),
                                                    at("b", 1),
                                                    at("c", 1),
                                                ]),
                                                generation: 0,
                                            })
                                        }
                                        (true, _) => json(ControlResp::Cursor {
                                            order: vec![],
                                            cursor: Some(vec![at("a", 1), at("b", 1), at("c", 1)]),
                                            generation: 0,
                                        }),
                                        (false, true) if matches!(read, Read::Timed) => {
                                            let by =
                                                |w: &str| at(w, (timed_at(w) < time_ms) as u64);
                                            json(ControlResp::Cursor {
                                                order: vec![],
                                                cursor: Some(vec![by("a"), by("b"), by("c")]),
                                                generation: 0,
                                            })
                                        }
                                        // (a window from the epoch: a time of 0 gone by)
                                        (false, _) if time_ms == 0 => panic!("a window from 0"),
                                        (false, true) if matches!(read, Read::Old) => {
                                            json(ControlResp::Cursor {
                                                order: vec![],
                                                cursor: Some(vec![
                                                    at("a", 1),
                                                    at("b", 0),
                                                    at("c", 0),
                                                ]),
                                                generation: 0,
                                            })
                                        }
                                        (false, true) => json(ControlResp::Cursor {
                                            order: vec![],
                                            cursor: Some(vec![at("a", 0), at("b", 0), at("c", 0)]),
                                            generation: 0,
                                        }),
                                        (false, false) => json(ControlResp::Cursor {
                                            order: vec![],
                                            cursor: None,
                                            generation: 0,
                                        }),
                                    }
                                }
                                Control::ReadCursor { cursor, times, .. } => {
                                    let stamp = |w: &str| match read {
                                        Read::TimedZero => 0,
                                        _ => timed_at(w),
                                    };
                                    // (asked for times, a timed node says each batch's)
                                    let timed = |bs: &[Bytes]| {
                                        let mut out = vec![];
                                        let mut ts = vec![];
                                        for b in bs {
                                            out.extend((b.len() as u32).to_le_bytes());
                                            out.extend_from_slice(b);
                                            let w = Batch::parse(b.clone()).unwrap().id.log.writer;
                                            ts.push(stamp(&w));
                                        }
                                        let body = crate::proto::encode_timed_batches(&ts, &out);
                                        Frame::new(Kind::TimedBatches, f.req_id, body)
                                    };
                                    let past =
                                        |w: &str| cursor.iter().any(|(x, _, s)| x == w && *s >= 1);
                                    let a_at =
                                        cursor.iter().find(|(x, _, _)| x == "a").map_or(0, |c| c.2);
                                    match read {
                                        Read::Straddles if a_at >= 3 && past("b") => batches(&[]),
                                        Read::Straddles if a_at >= 3 => {
                                            batches(&[keyed("b", b"x"), keyed("c", b"y")])
                                        }
                                        Read::Straddles => batches(&[
                                            straddling(),
                                            keyed("b", b"x"),
                                            keyed("c", b"y"),
                                        ]),
                                        Read::Timed | Read::TimedZero if past("a") && past("b") => {
                                            timed(&[])
                                        }
                                        Read::Timed if !times => panic!("a read without times"),
                                        Read::Timed | Read::TimedZero if past("a") => {
                                            timed(&[keyed("b", b"x"), keyed("c", b"y")])
                                        }
                                        Read::Timed | Read::TimedZero => timed(&[
                                            keyed("a", b"x"),
                                            keyed("b", b"x"),
                                            keyed("c", b"y"),
                                        ]),
                                        Read::TimedTorn => Frame::new(
                                            Kind::TimedBatches,
                                            f.req_id,
                                            vec![5, 0, 0, 0].into(),
                                        ),
                                        _ if past("a") && past("b") => batches(&[]),
                                        Read::Batches | Read::Lacks | Read::Old if past("a") => {
                                            batches(&[keyed("b", b"x"), keyed("c", b"y")])
                                        }
                                        Read::Batches | Read::Lacks | Read::Old => batches(&[
                                            keyed("a", b"x"),
                                            keyed("b", b"x"),
                                            keyed("c", b"y"),
                                        ]),
                                        Read::Truncated => Frame::new(
                                            Kind::Batches,
                                            f.req_id,
                                            vec![9, 0, 0, 0, 1].into(),
                                        ),
                                        Read::Garbage => {
                                            let mut out =
                                                crate::proto::PEER_PROTOCOL.to_le_bytes().to_vec();
                                            out.extend([1, 2, 3]);
                                            Frame::new(Kind::Batches, f.req_id, out.into())
                                        }
                                        Read::Gone => return,
                                        Read::Unexpected => json(ControlResp::Cursor {
                                            order: vec![],
                                            cursor: None,
                                            generation: 0,
                                        }),
                                        Read::Empty if past("a") => {
                                            batches(&[keyed("b", b"x"), keyed("c", b"y")])
                                        }
                                        Read::Empty => batches(&[]),
                                    }
                                }
                                other => panic!("{other:?}"),
                            },
                        };
                        let mut b = bytes::BytesMut::new();
                        out.encode_into(&mut b);
                        if c.write_all(&b).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        addr
    }

    /// A consumer resumed past "a"'s copy of x (another process delivered it): what it delivers.
    async fn resumed(addr: &str) -> (Vec<Event>, Consumer) {
        resumed_at(addr, 1).await
    }

    /// The same, resumed at `a_at` in "a"'s log.
    async fn resumed_at(addr: &str, a_at: u64) -> (Vec<Event>, Consumer) {
        let mut r = opened_at(addr, a_at);
        let evs = r.poll(1 << 20).await.unwrap();
        (evs, r)
    }

    /// A consumer at `at` (writer, sequence) in each log named, not yet polled.
    fn opened_with(addr: &str, at: &[(&str, u64)]) -> Consumer {
        let client = Client::connect(&[addr], "tok").unwrap();
        let log = |w: &str| LogId {
            stream: "s".into(),
            writer: w.into(),
            epoch: 1,
        };
        let cursor: Cursor = at.iter().map(|&(w, s)| (log(w), s)).collect();
        client.consumer_at("s", cursor)
    }

    /// A consumer at `a_at` in "a"'s log, not yet polled.
    fn opened_at(addr: &str, a_at: u64) -> Consumer {
        let client = Client::connect(&[addr], "tok").unwrap();
        let log = |w: &str| LogId {
            stream: "s".into(),
            writer: w.into(),
            epoch: 1,
        };
        let cursor: Cursor = [(log("a"), a_at)].into();
        client.consumer_at("s", cursor)
    }

    /// Why (rule `rebuild`): read back, the copy it is past is indexed and "b"'s later copy of
    /// x skipped, counted; "c"'s y, a new id, delivered.
    #[tokio::test]
    async fn a_rebuild_read_back_skips_the_later_copy_and_counts_it() {
        let (evs, r) = resumed(&node(100, Read::Batches, true).await).await;
        assert_eq!(
            evs.iter().map(|e| e.writer.as_str()).collect::<Vec<_>>(),
            ["c"]
        );
        assert_eq!((r.duplicates_skipped(), r.dedup_overflowed()), (1, 0));
        assert!(!r.dedup_rebuild_stopped(), "it read back the window");
    }

    /// Why (rule `whole`): a read back that does not come whole (no answer, a truncated answer,
    /// bytes that are no batch, times that are not there, nothing where the node said it held more, no position for the
    /// window, a node that lacks the copy it is past) indexes nothing it can trust: the
    /// consumer delivers nothing, and asks again, rather than let the later copy through.
    #[tokio::test]
    async fn a_rebuild_that_reads_back_nothing_whole_delivers_nothing() {
        for (read, back) in [
            (Read::Truncated, true),
            (Read::Garbage, true),
            (Read::Gone, true),
            (Read::TimedTorn, true),
            (Read::Empty, true),
            (Read::Lacks, true),
            (Read::Batches, false),
        ] {
            // (and says it waits: an empty poll would say it is caught up)
            let mut r = opened_at(&node(100, read, back).await, 1);
            let e = r.poll(1 << 20).await.unwrap_err();
            assert!(format!("{e:#}").contains("waits"), "{e:#}");
            assert_eq!(
                r.duplicates_skipped(),
                0,
                "nothing delivered, nothing skipped"
            );
        }
    }

    /// Why: of a batch the cursor stands inside, only the events before it are indexed: "a"'s
    /// z, past the cursor, is delivered, and "b"'s x, a copy of the x before it, skipped.
    #[tokio::test]
    async fn a_rebuild_indexes_a_batch_only_up_to_the_cursor_inside_it() {
        let (evs, r) = resumed_at(&node(100, Read::Straddles, true).await, 2).await;
        let got: Vec<_> = evs.iter().map(|e| (e.writer.as_str(), e.seq)).collect();
        // (z is "a"'s at 2)
        assert_eq!(got, [("a", 2), ("c", 0)]);
        assert_eq!(r.duplicates_skipped(), 1);
    }

    /// Why: a node of a version before `ReadCursor::times` says no node time, and the rebuild
    /// reads back the window by the consumer's clock (the fallback, counted; spec/README "Not
    /// verified"): "a"'s copy, older than the window by now, is not read back, and "b"'s x is
    /// delivered. "c"'s y too. (And a log with nothing in the window read back would find no
    /// end, and the consumer wait for ever.)
    #[tokio::test]
    async fn an_untimed_node_s_copy_older_than_the_consumer_s_window_is_not_read_back() {
        let (evs, r) = resumed(&node(100, Read::Old, true).await).await;
        assert_eq!(
            evs.iter().map(|e| e.writer.as_str()).collect::<Vec<_>>(),
            ["b", "c"]
        );
        assert_eq!(r.duplicates_skipped(), 0);
        assert!(r.dedup_untimed() > 0);
    }

    /// Why (an earlier change's review, finding 1): a consumer restarted from a cursor that lags by more than
    /// the window reads back the window before its cursor in the nodes' time: "a"'s copy, taken
    /// two hours ago, is read back and indexed, and "b"'s, taken a second later, is skipped.
    #[tokio::test]
    async fn a_lagging_restart_reads_back_the_window_before_its_cursor_by_node_time() {
        let (evs, r) = resumed(&node(100, Read::Timed, true).await).await;
        assert_eq!(
            evs.iter().map(|e| e.writer.as_str()).collect::<Vec<_>>(),
            ["c"]
        );
        assert_eq!((r.duplicates_skipped(), r.dedup_untimed()), (1, 0));
    }

    /// Why (an earlier change's review; rule `window gap`): a node's batches past the cursor may be older
    /// than ones it read back before it, of other logs. A copy within the window of the one
    /// held is skipped, whichever came first; one a window or more before it is another event.
    #[test]
    fn an_id_a_window_before_the_one_held_is_another_event() {
        let mut s = Seen::new(60_000, 100);
        assert!(s.admit(b"x", 200_000));
        assert!(!s.admit(b"x", 150_000), "a copy half a window before");
        assert!(s.admit(b"x", 100_000), "an event a window and more before");
        // (a window apart exactly: another event; a millisecond less, a copy)
        let mut s = Seen::new(60_000, 100);
        assert!(s.admit(b"x", 200_000));
        assert!(!s.admit(b"x", 140_001), "a copy within the window");
        assert!(s.admit(b"x", 140_000), "an event a window before");
    }

    /// Why (an earlier change's review): a node says no time (0) for a batch it read from a pack. A rebuild
    /// whose probe gets 0 at its cursor has no node time to go by: counted untimed, as a batch
    /// without one is, and gone by the newest node time seen, never by 0 (a window from the
    /// epoch: every id read back held for good).
    #[tokio::test]
    async fn a_rebuild_whose_probe_gets_no_time_counts_it_untimed() {
        let addr = node(100, Read::TimedZero, true).await;
        let (want, timed) = resumed(&node(100, Read::Timed, true).await).await;
        let (evs, r) = resumed(&addr).await;
        assert_eq!(evs, want, "b's x a copy of a's, read back");
        assert_eq!(timed.dedup_untimed(), 0);
        // (the probe's, and each batch it went on to index with none)
        assert_eq!(r.dedup_untimed(), 3);
    }

    /// Why: a node that answers a read with a kind no read has is not counted among those
    /// that answered it: counted, it would say nothing past the cursor, and a poll of too few
    /// nodes that did take it for caught up. The poll fails, naming what came.
    #[tokio::test]
    async fn a_read_answered_by_another_kind_is_not_an_answer() {
        let mut r = opened_with(&node(100, Read::Unexpected, true).await, &[]);
        let e = r.poll(1 << 20).await.unwrap_err();
        assert!(format!("{e:#}").contains("unexpected ControlResp"), "{e:#}");
    }

    /// Why (an earlier change's review): a rebuild reads back, by sequence, what its cursor is past, which in
    /// another log may be far later than the batch past its cursor that a poll reads next. No id
    /// is let go by those later times while it reads back: "x", at the cursor's time, is held
    /// for the copy of it the poll reads after.
    #[test]
    fn a_rebuild_lets_no_id_go_by_a_time_past_the_cursor_s() {
        let mut s = Seen::new(60_000, 100);
        s.hold = 1_000;
        assert!(s.index(b"x", 1_000));
        assert!(s.index(b"y", 600_000));
        s.hold = u64::MAX;
        assert!(!s.admit(b"x", 1_500), "x's copy");
    }

    /// Why (an earlier change's review): a node whose answer with times does not read (damaged, or times
    /// that are not one a batch) is passed over for the stream's next node, as one that does not
    /// answer is, rather than the poll failing on it: the next node's batches are delivered.
    #[tokio::test]
    async fn a_poll_passes_over_a_node_whose_timed_answer_does_not_read() {
        let good = node(100, Read::Timed, true).await;
        let torn = node_also(100, Read::TimedTorn, true, Some(good)).await;
        let mut r = opened_with(&torn, &[]);
        let evs = r.poll(1 << 20).await.unwrap();
        assert_eq!(
            evs.iter().map(|e| e.writer.as_str()).collect::<Vec<_>>(),
            ["a", "c"]
        );
    }

    /// Why (an earlier change's review): a rebuild whose probe of when the node took the batch at its cursor
    /// gets no time goes by the consumer's clock, counted as a batch without one is.
    #[tokio::test]
    async fn a_rebuild_that_gets_no_time_at_its_cursor_counts_it_untimed() {
        let mut r = opened_at(&node(100, Read::TimedTorn, true).await, 1);
        assert!(r.poll(1 << 20).await.is_err(), "it waits");
        assert_eq!(r.dedup_untimed(), 1);
    }

    /// Why (an earlier change's review): a node's answer with times has none for a batch it read from a pack
    /// (0). Taken by the consumer's clock, such a batch read before the node's older ones (a
    /// consumer catching up hours behind) held its id far past the window by node time, and a
    /// send of it after the window was dropped. It goes by the newest node time seen; read
    /// before any, by the first that comes.
    #[test]
    fn a_batch_with_no_time_goes_by_the_nodes_time_not_the_consumers() {
        let mut s = Seen::new(60_000, 100);
        let hours_ago = wall_ms() - 7_200_000;
        let at = s.at(Some(&[0]), 0);
        assert!(s.index(b"x", at));
        let at = s.at(Some(&[hours_ago]), 0);
        assert!(s.index(b"y", at));
        let at = s.at(Some(&[hours_ago + 61_000]), 0);
        assert!(s.index(b"x", at), "x held by the consumer's clock");
        assert_eq!(s.at(Some(&[0]), 0), hours_ago + 61_000);
        assert_eq!(s.untimed, 2);
    }

    /// Why (an earlier change's review, finding 1): the window goes by when the node took each batch: an id
    /// sent again an hour after its first copy, past the window, is new to the write path, and
    /// a consumer catching up that reads both at once delivers both. Untimed (a node before
    /// times), it goes by the consumer's clock: read at once, the later is skipped, and both
    /// are counted untimed.
    #[test]
    fn an_id_sent_again_after_the_window_by_node_time_is_delivered() {
        let client = Client::connect(&["tcp://127.0.0.1:1"], "tok").unwrap();
        let mut c = client.consumer_at("s", Default::default());
        c.seen = Some(Seen::new(60_000, 100));
        let mut body = vec![];
        for (seq, w) in [(0, "a"), (1, "a")] {
            let log = LogId {
                stream: "s".into(),
                writer: w.into(),
                epoch: 1,
            };
            // (the two an hour apart by event time, which decides nothing)
            let t = seq * 3_600_000_000;
            let b = Batch::encode_keyed(&log, seq, &[(t, b"x", b"p")]).unwrap();
            body.extend((b.len() as u32).to_le_bytes());
            body.extend_from_slice(&b);
        }
        let body = Bytes::from(body);
        let evs = c
            .take(body.clone(), Some(&[1_000, 3_601_000]))
            .unwrap()
            .unwrap();
        assert_eq!(
            (evs.len(), c.duplicates_skipped(), c.dedup_untimed()),
            (2, 0, 0)
        );
        c.seen = Some(Seen::new(60_000, 100));
        c.cursor = Default::default();
        let evs = c.take(body, None).unwrap().unwrap();
        assert_eq!(
            (evs.len(), c.duplicates_skipped(), c.dedup_untimed()),
            (1, 1, 2)
        );
    }

    /// Why: past a cap's worth of what it reads beyond the cursor the rebuild stops, and says
    /// so: what it did not read back is not exact.
    #[tokio::test]
    async fn a_rebuild_at_its_cap_stops_and_says_so() {
        let (_, r) = resumed(&node(1, Read::Batches, true).await).await;
        assert!(r.dedup_rebuild_stopped());
        // (the window's own cap of 1, as "c"'s y comes: an id, x, let go)
        assert_eq!(r.dedup_overflowed(), 1);
    }

    /// Why (an earlier change's review): at the window's cap the rebuild lets the oldest ids go, as the
    /// live path does, and keeps the newest: of x, z (a's), x (b's) and y (c's), read back in
    /// that order under a cap of 1, y is held, and the ids let go are counted.
    #[tokio::test]
    async fn a_rebuild_at_its_id_cap_keeps_the_newest_ids() {
        let past = [("a", 3), ("b", 1), ("c", 1)];
        let mut r = opened_with(&node(1, Read::Straddles, true).await, &past);
        r.poll(1 << 20).await.unwrap();
        let s = r.seen.as_ref().unwrap();
        let held = |k: &[u8]| s.ids.contains_key(&proto::id_digest(k));
        assert!(held(b"y") && !held(b"x") && !held(b"z"));
        assert_eq!(r.dedup_overflowed(), 3);
    }

    /// Why (an earlier change's review): what the rebuild reads back is indexed, not delivered: an id it
    /// meets twice there (both copies below the cursor) is no copy it skipped.
    #[tokio::test]
    async fn a_rebuild_counts_no_id_it_reads_back_twice_as_skipped() {
        let mut r = opened_with(&node(100, Read::Batches, true).await, &[("a", 1), ("b", 1)]);
        r.poll(1 << 20).await.unwrap();
        assert_eq!(r.duplicates_skipped(), 0);
    }

    /// Why (an earlier change's review): a consumer's window holds no more ids than its own cap (1M by
    /// default, about 45 MB) or a lower one it is set to, whatever its nodes keep.
    #[tokio::test]
    async fn a_consumer_s_window_is_capped_by_its_own_setting_too() {
        let mut r = opened_at(&node(100, Read::Batches, true).await, 1);
        r.set_dedup_max_entries(1);
        r.poll(1 << 20).await.unwrap();
        assert_eq!(r.seen.as_ref().unwrap().cap, 1);
        let mut r = opened_at(&node(u64::MAX, Read::Batches, true).await, 1);
        r.poll(1 << 20).await.unwrap();
        assert_eq!(r.seen.as_ref().unwrap().cap, DEDUP_MAX_ENTRIES as usize);
    }

    /// Why: what the rebuild reads past the cursor (the logs it does not read back) counts
    /// towards the cap too: at a cap of 2, "b"'s x and "c"'s y past it stop it, counted, though
    /// it indexed one id.
    #[tokio::test]
    async fn a_rebuild_stops_at_its_cap_of_what_it_read_past_the_cursor() {
        let (evs, r) = resumed(&node(2, Read::Batches, true).await).await;
        assert_eq!(
            evs.iter().map(|e| e.writer.as_str()).collect::<Vec<_>>(),
            ["c"]
        );
        assert_eq!((r.duplicates_skipped(), r.dedup_overflowed()), (1, 0));
        assert!(r.dedup_rebuild_stopped());
    }
}

#[cfg(test)]
mod props_latest {
    use super::*;
    use proptest::prelude::*;
    use std::time::Duration;

    proptest! {
        /// Why: a put is acknowledged on two of three nodes, and a node behind answers without
        /// it: the newest values are merged from enough nodes' answers, each key's newest by
        /// the order its node answers with it (crates/models/src/latest.rs, `NewestAcked`), the
        /// smaller value of two of one order (a conflicting retry), and nothing below the
        /// highest floor among them: a node that has not heard of a delete gives what it took
        /// (`NotResurrected`). Here against a reference: every key's newest over every answer
        /// above that floor, whatever the order the answers come in.
        #[test]
        fn the_newest_values_are_each_key_s_newest_over_every_answer_above_the_floor(
            puts in prop::collection::vec((0u8..3, 0u64..3, 0u64..3, any::<u8>()), 0..8),
            holders in prop::collection::vec(1u8..8, 8),
            floors in prop::collection::vec(0u64..3, 3),
            asked in prop::sample::subsequence(vec![0usize, 1, 2], 1..=3),
        ) {
            // put i: key, time, epoch, value; its order (time, writer, epoch, seq i % 2): two
            // puts may share one
            let newer = |a: &(LatestOrder, u8), b: &(LatestOrder, u8)| a.0 > b.0 || (a.0 == b.0 && a.1 < b.1);
            let answer = |n: usize| {
                let mut m: BTreeMap<u8, (LatestOrder, u8)> = BTreeMap::new();
                for (i, &(k, t, e, v)) in puts.iter().enumerate() {
                    let x = ((t, "w".to_string(), e, i as u64 % 2), v);
                    if holders[i] & (1 << n) != 0 && e >= floors[n] && m.get(&k).is_none_or(|y| newer(&x, y)) {
                        m.insert(k, x);
                    }
                }
                m
            };
            let answers: Vec<LatestAnswer> = (asked.iter())
                .map(|&n| {
                    let (entries, order) = (answer(n).into_iter())
                        .map(|(k, (o, v))| ((vec![k], vec![v]), o))
                        .unzip();
                    (entries, order, floors[n])
                })
                .collect();
            let floor = asked.iter().map(|&n| floors[n]).max().unwrap();
            let mut want: BTreeMap<u8, (LatestOrder, u8)> = BTreeMap::new();
            for &n in &asked {
                for (k, x) in answer(n) {
                    if x.0.2 >= floor && want.get(&k).is_none_or(|w| newer(&x, w)) {
                        want.insert(k, x);
                    }
                }
            }
            let (entries, order) = (want.into_iter())
                .map(|(k, (o, v))| ((vec![k], vec![v]), o))
                .unzip();
            let want: LatestAnswer = (entries, order, floor);
            prop_assert_eq!(merge_latest(answers.clone()), want.clone());
            let mut back = answers;
            back.reverse();
            prop_assert_eq!(merge_latest(back), want);
        }
    }

    /// A stand-in node: no list of the stream's nodes (the client asks them all), and
    /// `answer` to `Latest`, `Position` and `CursorAt`.
    async fn latest_node(answer: ControlResp) -> String {
        latest_node_after(answer, Duration::ZERO, Default::default()).await
    }

    /// `latest_node`, answering a `Latest` after `wait`, counted in `asked`.
    async fn latest_node_after(
        answer: ControlResp,
        wait: Duration,
        asked: Arc<std::sync::atomic::AtomicUsize>,
    ) -> String {
        use crate::proto::Frame;
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        let body = Bytes::from(serde_json::to_vec(&answer).unwrap());
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let (body, asked) = (body.clone(), asked.clone());
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        let out = match f.kind {
                            Kind::Hello => Frame::new(
                                Kind::Ack,
                                f.req_id,
                                crate::proto::PEER_PROTOCOL.to_le_bytes().to_vec().into(),
                            ),
                            _ => match serde_json::from_slice(&f.body).unwrap() {
                                Control::Latest { .. }
                                | Control::Position { .. }
                                | Control::CursorAt { .. } => {
                                    asked.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                    tokio::time::sleep(wait).await;
                                    Frame::new(Kind::ControlResp, f.req_id, body.clone())
                                }
                                _ => Frame::new(Kind::Error, f.req_id, Bytes::from_static(b"no")),
                            },
                        };
                        let mut b = bytes::BytesMut::new();
                        out.encode_into(&mut b);
                        c.write_all(&b).await.unwrap();
                    }
                });
            }
        });
        addr
    }

    /// Why: one node's answer, the stream's preferred node's, missed a put the other two
    /// acknowledged (CI run 47244843651): the client asks as many as meet every two, wherever
    /// the node behind is among them.
    #[tokio::test]
    async fn the_newest_values_hold_a_put_the_preferred_node_missed() {
        let behind = latest_node(ControlResp::Latest {
            entries: vec![(vec![1], vec![1])],
            order: vec![(1, "w".into(), 1, 0)],
            floor: 0,
        })
        .await;
        let held = || ControlResp::Latest {
            entries: vec![(vec![1], vec![2]), (vec![2], vec![9])],
            order: vec![(2, "w".into(), 1, 1), (0, "w".into(), 1, 2)],
            floor: 0,
        };
        let (a, b) = (latest_node(held()).await, latest_node(held()).await);
        for nodes in [[&behind, &a, &b], [&a, &behind, &b], [&a, &b, &behind]] {
            let client = Client::connect(&nodes, "tok").unwrap();
            let (entries, ..) = client.latest_ordered("state").await.unwrap();
            assert_eq!(entries, [(vec![1], vec![2]), (vec![2], vec![9])]);
            let got = client.latest("state").await.unwrap();
            let want = vec![
                (vec![1], Bytes::from_static(&[2])),
                (vec![2], Bytes::from_static(&[9])),
            ];
            assert_eq!(
                got,
                want,
                "the node behind at {:?}",
                nodes.iter().position(|n| *n == &behind)
            );
        }
    }

    /// Why: fewer answers than meet every two copies could miss an acknowledged put: the read
    /// fails, saying how many answered, rather than give one node's values as the newest (a
    /// node down, one answering something else).
    #[tokio::test]
    async fn the_newest_values_are_refused_when_too_few_nodes_answer() {
        let down = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            format!("tcp://{}", l.local_addr().unwrap())
        };
        let other = latest_node(ControlResp::Committed).await;
        let one = latest_node(ControlResp::Latest {
            entries: vec![],
            order: vec![],
            floor: 0,
        })
        .await;
        let client = Client::connect(&[down, other, one], "tok").unwrap();
        let e = client.latest("state").await.unwrap_err();
        assert!(
            format!("{e:#}").contains("1 of the 2 nodes needed answered"),
            "{e:#}"
        );
    }

    /// Why: the nodes a read needs are asked at once, as a consumer's are not: one after
    /// another, each answer's time adds to the read's.
    #[tokio::test]
    async fn the_nodes_a_read_of_the_newest_values_needs_are_asked_at_once() {
        let wait = Duration::from_millis(150);
        let answer = || ControlResp::Latest {
            entries: vec![],
            order: vec![],
            floor: 0,
        };
        let mut nodes = vec![];
        for _ in 0..3 {
            nodes.push(latest_node_after(answer(), wait, Default::default()).await);
        }
        let client = Client::connect(&nodes, "tok").unwrap();
        client.latest("state").await.unwrap(); // (the connections, dialled)
        let start = crate::clock::now();
        client.latest("state").await.unwrap();
        let took = crate::clock::now() - start;
        assert!(took < wait * 2, "{took:?}");
    }

    /// Why: a read asks the nodes it needs and no more while they answer, and the next for one
    /// that fails (a node down): it reads as long as enough of the stream's nodes answer.
    #[tokio::test]
    async fn a_read_of_the_newest_values_asks_the_next_node_for_one_that_fails_and_no_more() {
        let answer = || ControlResp::Latest {
            entries: vec![(vec![1], vec![2])],
            order: vec![(2, "w".into(), 1, 1)],
            floor: 0,
        };
        // (the stream's preferred node, asked first, answers at once, the others in 100 ms: an
        // ask beyond the two needed would reach one before the read ends)
        use std::sync::atomic::Ordering::Relaxed;
        let asked: Arc<std::sync::atomic::AtomicUsize> = Default::default();
        let mut nodes = vec![];
        for i in 0..3 {
            let wait = Duration::from_millis(if i == 2 { 0 } else { 100 });
            nodes.push(latest_node_after(answer(), wait, asked.clone()).await);
        }
        let client = Client::connect(&nodes, "tok").unwrap();
        assert_eq!(client.preferred("state"), 2);
        let want = vec![(vec![1], Bytes::from_static(&[2]))];
        client.latest("state").await.unwrap(); // (the connections, dialled)
        asked.store(0, Relaxed);
        assert_eq!(client.latest("state").await.unwrap(), want);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(asked.load(Relaxed), 2, "asked");
        for down in 0..3 {
            let mut nodes = nodes.clone();
            nodes[down] = {
                let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                format!("tcp://{}", l.local_addr().unwrap())
            };
            let client = Client::connect(&nodes, "tok").unwrap();
            assert_eq!(
                client.latest("state").await.unwrap(),
                want,
                "node {down} down"
            );
        }
    }

    /// Why: a cluster of one node keeps one copy, and its node's answer is the newest values
    /// (the Community node runs alone).
    #[tokio::test]
    async fn the_newest_values_of_a_cluster_of_one_are_its_node_s() {
        let one = latest_node(ControlResp::Latest {
            entries: vec![(vec![1], vec![2])],
            order: vec![(2, "w".into(), 1, 1)],
            floor: 0,
        })
        .await;
        let client = Client::connect(&[one], "tok").unwrap();
        let got = client.latest("state").await.unwrap();
        assert_eq!(got, vec![(vec![1], Bytes::from_static(&[2]))]);
    }

    /// Why: a node from before the order was answered gives keys and values only: its answer
    /// is taken alone, as before, never mixed with others by a guess.
    #[test]
    fn an_answer_without_its_order_is_taken_alone() {
        let old = (vec![(b"k".to_vec(), b"old".to_vec())], vec![], 0);
        let new = (
            vec![(b"k".to_vec(), b"new".to_vec())],
            vec![(9, "w".into(), 1, 0)],
            0,
        );
        assert_eq!(merge_latest(vec![old.clone(), new.clone()]), old);
        assert_eq!(merge_latest(vec![new.clone(), old]), new);
    }

    proptest! {
        /// Why (the Resume model's rule A, `ResumeLogs`' `LogFloor`): a reopen keeps the join
        /// of its nodes' positions of the highest generation, whatever their orders say (a late
        /// commit stamped after an acknowledged one is behind it on some log, and the join
        /// keeps the acknowledged), and whichever node is asked first; a node before protocol 9
        /// answers generation 0. An answer of no position says nothing of the others. Here
        /// against a reference: per writer log the highest seq of the top generation's answers.
        #[test]
        fn a_reopen_keeps_the_join_of_its_nodes_positions_of_the_highest_generation(
            answers in prop::collection::vec(
                (prop::option::of(prop::collection::btree_map(0u64..2, 0u64..9, 1..3)), 0u64..3), 1..4),
        ) {
            let asked: Vec<_> = answers.iter().enumerate().map(|(i, (c, g))| {
                let cursor = c.as_ref().map(|c| c.iter().map(|(&e, &s)| ("w".to_string(), e, s)).collect());
                (i, (cursor, vec![(i as u64, "w".to_string(), 1, 0)], *g))
            }).collect();
            let top = answers.iter().filter(|a| a.0.is_some()).map(|a| a.1).max();
            let mut want: BTreeMap<u64, u64> = BTreeMap::new();
            for (c, g) in &answers {
                if let (Some(c), true) = (c, Some(*g) == top) {
                    c.iter().for_each(|(&e, &s)| { let x = want.entry(e).or_default(); *x = (*x).max(s); });
                }
            }
            // (an entry at its start reads as one not named: either way)
            let read = |c: Option<proto::WireCursor>| c.map(|c| c.into_iter().filter(|x| x.2 > 0).collect::<Vec<_>>());
            let want = read(top.map(|_| want.into_iter().map(|(e, s)| ("w".to_string(), e, s)).collect()));
            let mut back = asked.clone();
            back.reverse();
            prop_assert_eq!(read(newest_position(asked).0), want.clone());
            prop_assert_eq!(read(newest_position(back).0), want);
        }
    }

    /// The answer of a node to `Position`: `seq` of writer "w", the order (`time`, "w", 1, 0)
    /// when `time` is some.
    fn at(seq: u64, time: Option<u64>) -> ControlResp {
        ControlResp::Cursor {
            cursor: Some(vec![("w".into(), 1, seq)]),
            order: time.into_iter().map(|t| (t, "w".into(), 1, 0)).collect(),
            generation: 0,
        }
    }

    /// Why: a consumer opened at a time starts at the cursor its node answers for that time
    /// (`CursorAt`), and an answer of no cursor fails rather than starting anywhere.
    #[tokio::test]
    async fn a_consumer_opened_at_a_time_starts_at_the_cursor_answered_for_it() {
        let node = latest_node(at(7, None)).await;
        let client = Client::connect(&[node], "tok").unwrap();
        let c = client.consumer("s", "g", Start::Time(5)).await.unwrap();
        assert_eq!(c.cursor().values().copied().collect::<Vec<_>>(), [7]);
        let node = latest_node(ControlResp::Committed).await;
        let client = Client::connect(&[node], "tok").unwrap();
        let e = client
            .consumer("s", "g", Start::Time(5))
            .await
            .err()
            .unwrap();
        assert!(format!("{e:#}").contains("unexpected"), "{e:#}");
    }

    /// Why: a commit is acknowledged on two of three nodes, and the third, just restarted and
    /// not repaired, answers the position before it (the one-node read Jepsen's cursor
    /// workload caught, a group resumed at 15 after 18; a late commit stamped after an
    /// acknowledged one is the ordering rule's, `MC_resume_node_time`, not this read's). A
    /// group reopens from as many nodes as meet every two (the Resume model,
    /// `MC_resume_max_merge_one_node`'s fault), wherever the node behind is among them, the
    /// stream's preferred node too.
    #[tokio::test]
    async fn a_group_reopens_at_a_commit_its_preferred_node_missed() {
        let start = || Start::Committed {
            or: Box::new(Start::Beginning),
        };
        let behind = latest_node(at(15, Some(1))).await;
        let (a, b) = (
            latest_node(at(18, Some(2))).await,
            latest_node(at(18, Some(2))).await,
        );
        let nothing = latest_node(ControlResp::Cursor {
            cursor: None,
            order: vec![],
            generation: 0,
        })
        .await;
        for stale in [&behind, &nothing] {
            for nodes in [[stale, &a, &b], [&a, stale, &b], [&a, &b, stale]] {
                let client = Client::connect(&nodes, "tok").unwrap();
                let c = client.consumer("s", "g", start()).await.unwrap();
                let at = nodes.iter().position(|n| n == &stale);
                assert_eq!(
                    c.cursor(),
                    &cursor_from_wire(vec![("w".into(), 1, 18)], "s"),
                    "{at:?}"
                );
                // (and as a door answers it, with its order: `Client::position`)
                let want = (
                    Some(vec![("w".into(), 1, 18)]),
                    vec![(2, "w".into(), 1, 0)],
                    0,
                );
                assert_eq!(client.position("g", "s").await.unwrap(), want, "{at:?}");
            }
        }
    }

    /// Why: during an upgrade nodes of protocol 7 and 8 answer a position as their newest
    /// record by their own clock, and a node just restarted (the one behind, not yet repaired)
    /// its older one. A reopen joins them, whichever is preferred, so it resumes at what the
    /// commit's two copies say, never behind: here node A behind at 15, B and C at 18.
    #[tokio::test]
    async fn a_reopen_joins_the_answers_of_nodes_before_rule_a_whichever_is_preferred() {
        let resumed = |nodes: Vec<String>| async move {
            let client = Client::connect(&nodes, "tok").unwrap();
            let start = Start::Committed {
                or: Box::new(Start::Beginning),
            };
            let c = client.consumer("s", "g", start).await.unwrap();
            c.cursor().values().copied().collect::<Vec<_>>()
        };
        let old = |seq| latest_node(at(seq, None));
        let behind = latest_node(at(15, Some(9))).await;
        let mut nodes = vec![behind, old(18).await, old(18).await];
        for _ in 0..3 {
            assert_eq!(resumed(nodes.clone()).await, vec![18]);
            nodes.rotate_left(1);
        }
    }

    /// Why: a reopen reads as many nodes as meet every two copies of a commit, and with fewer
    /// up (5 nodes, 2 down: 3 of the 4 it needs) it reads on from those that answer, the
    /// newest of them, no worse than the one node it read before, rather than fail every
    /// reopen; with none answering it fails, saying so.
    #[tokio::test]
    async fn a_reopen_reads_on_from_the_nodes_that_answer_with_two_of_five_down() {
        let down = || {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            format!("tcp://{}", l.local_addr().unwrap())
        };
        let start = || Start::Committed {
            or: Box::new(Start::Beginning),
        };
        let mut nodes = vec![
            down(),
            down(),
            latest_node(at(18, Some(2))).await,
            latest_node(at(18, Some(2))).await,
            latest_node(at(15, Some(1))).await,
        ];
        for _ in 0..5 {
            let client = Client::connect(&nodes, "tok").unwrap();
            let c = client.consumer("s", "g", start()).await.unwrap();
            let got: Vec<u64> = c.cursor().values().copied().collect();
            assert_eq!(got, [18], "{nodes:?}");
            nodes.rotate_left(1);
        }
        // every one up, the commit on the two asked last of the 4 needed (3 would miss it)
        let mut nodes = vec![];
        for seq in [15, 15, 15, 18, 18] {
            nodes.push(latest_node(at(seq, Some(seq))).await);
        }
        let first = Client::connect(&nodes, "tok").unwrap().preferred("s");
        nodes.rotate_right(first);
        let client = Client::connect(&nodes, "tok").unwrap();
        let c = client.consumer("s", "g", start()).await.unwrap();
        assert_eq!(c.cursor().values().copied().collect::<Vec<_>>(), [18]);
        let other = latest_node(ControlResp::Committed).await;
        let client = Client::connect(&[other.clone(), other, down()], "tok").unwrap();
        let e = client.consumer("s", "g", start()).await.err().unwrap();
        assert!(
            format!("{e:#}").contains("0 of the 2 nodes needed answered"),
            "{e:#}"
        );
    }
}

/// A dedup id as it travels (the Seed model in crates/models/src/seed.rs).
#[cfg(test)]
mod props_dedup_id {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: each node hashes dedup ids by a secret of its own, so that no producer crafts
        /// two ids of one digest; an id the SDK hashed first, by a hash anyone computes,
        /// would collide before the nodes ever saw it. An id up to `MAX_KEY` bytes travels as
        /// it is; a longer one as its 128-bit digest. What this process indexes ids by (a
        /// consumer's window, the batches in flight) is hashed by a secret of its own.
        #[test]
        fn a_dedup_id_travels_as_itself(id in prop::collection::vec(any::<u8>(), 0..1100)) {
            let key = dedup_key(&id);
            match id.len() {
                n if n <= proto::MAX_KEY => prop_assert_eq!(&key, &id),
                _ => prop_assert_eq!(key, xxhash_rust::xxh3::xxh3_128(&id).to_le_bytes().to_vec()),
            }
            prop_assert_eq!(proto::id_digest(&id), proto::id_digest(&id));
            prop_assert_ne!(proto::id_digest(b"a"), xxhash_rust::xxh3::xxh3_64(b"a"));
        }
    }
}

/// The producer's window against a reference: a batch goes at once while fewer than 128
/// (`MAX_IN_FLIGHT`) are in flight and, with their bytes, it fits 8 MiB (`MAX_IN_FLIGHT_BYTES`;
/// or none is in flight); else `flush` waits for an ack. The node here answers nothing, so a batch that
/// has to wait waits for good.
#[cfg(test)]
mod model_window {
    use super::*;
    use proptest::prelude::*;

    /// Why (rule `known`, `MC_dedup_read_window_unknown`): a consumer that keeps a window and
    /// knows none waits when no node says the stream's, rather than read past a copy it would
    /// skip; one that keeps none (`dedup_cap` 0), or knows the window, or was answered, reads.
    #[test]
    fn a_read_waits_only_for_a_window_it_keeps_and_no_node_said() {
        for answered in [false, true] {
            for knows in [false, true] {
                for cap in [0, 1, DEDUP_MAX_ENTRIES] {
                    let want = !answered && !knows && cap != 0;
                    assert_eq!(
                        waits_for_window(answered, knows, cap),
                        want,
                        "{answered} {knows} {cap}"
                    );
                }
            }
        }
    }

    /// Why: one writer log's throughput is its window over the round trip. Eight batches held
    /// a log of single-event batches to 8 per round trip (the market-data benchmark's
    /// unbatched profile: 41.6 s p99), while eight full batches are the memory a producer may
    /// hold; so the window counts batches and bytes.
    #[test]
    fn a_batch_goes_at_once_while_the_window_has_room_for_it() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        // (mixed, to the bytes' bound; or small, to the count's)
        let sizes = prop_oneof![
            prop::collection::vec(prop_oneof![1usize..64, 512usize << 10..1 << 20], 1..160),
            prop::collection::vec(1usize..64, 100..200),
        ];
        proptest!(ProptestConfig::with_cases(16), |(sizes in sizes)| {
            rt.block_on(async {
                let mut client = Client::connect(&["tcp://127.0.0.1:1"], "tok").unwrap();
                client.set_append_deadline(std::time::Duration::from_secs(600)).unwrap();
                let mut p = client.producer("s", "w");
                p.set_compression(false);
                // in flight, the batches of them and their bytes; unanswered appends; the batch
                // held, its events and bytes (past COALESCE_AT unanswered, events join it while
                // it stays within the batch limits, else start a new one and send the one held:
                // the window counts batches, and each flush keeps its own place in flight)
                let (mut n, mut batches, mut bytes) = (0usize, 0usize, 0usize);
                let (mut busy, mut held, mut held_events, mut held_bytes) = (0, false, 0, 0);
                for size in sizes {
                    let payload = vec![7; size];
                    p.send(0, b"", &payload);
                    let len = Batch::encode_keyed(&p.log, p.next_seq, &[(0, &b""[..], &payload[..])])
                        .unwrap()
                        .len();
                    let raw = 14 + size;
                    let holds = busy >= COALESCE_AT && batches < 128 && bytes + raw <= 8 << 20;
                    let joins = holds && held && held_events < 4096 && held_bytes + raw <= 1 << 20;
                    let goes = holds || n == 0 || (batches < 128 && bytes + len <= 8 << 20);
                    // (one that goes has all the time it takes; one that waits waits for good)
                    let wait = std::time::Duration::from_millis(if goes { 10_000 } else { 50 });
                    let went = tokio::time::timeout(wait, p.flush()).await;
                    prop_assert_eq!(went.is_ok(), goes, "{} in flight of {} bytes, then {}", n, bytes, len);
                    if !goes {
                        break;
                    }
                    prop_assert!(went.unwrap().is_ok());
                    if joins {
                        (held_events, held_bytes) = (held_events + 1, held_bytes + raw);
                        (n, bytes) = (n + 1, bytes + raw);
                    } else if holds {
                        busy += held as usize;
                        (held, held_events, held_bytes) = (true, 1, raw);
                        (n, batches, bytes) = (n + 1, batches + 1, bytes + raw);
                    } else {
                        (n, batches, bytes, busy) = (n + 1, batches + 1, bytes + len, busy + 1);
                    }
                    prop_assert_eq!(p.in_flight(), n);
                }
                Ok(())
            })?;
        });
    }

    /// Why: an append task that panics never reports its batch, whose bytes stayed counted in
    /// flight; past 8 MiB of them the window would be one batch for good, saying nothing.
    #[tokio::test]
    async fn a_task_that_panicked_leaves_no_bytes_in_the_window() {
        let mut client = Client::connect(&["tcp://127.0.0.1:1"], "tok").unwrap();
        client
            .set_append_deadline(std::time::Duration::from_secs(600))
            .unwrap();
        let mut p = client.producer("s", "w");
        p.fly(
            vec![],
            b"its bytes",
            false,
            tokio::spawn(async { panic!("an append task") }),
        );
        p.send(0, b"", b"x");
        assert!(p.sync().await.is_err());
        // (the panicked one's bytes gone; the batch the sync sent first still in flight)
        assert_eq!(
            (p.in_flight(), p.flying_bytes),
            (1, p.in_flight[0].bytes.len())
        );
        for _ in 0..2 {
            p.send(0, b"", b"x");
            let went = tokio::time::timeout(std::time::Duration::from_secs(10), p.flush()).await;
            assert!(
                went.is_ok_and(|r| r.is_ok()),
                "a small batch beside one in flight"
            );
        }
        assert_eq!(p.in_flight(), 3);
    }
}

/// Coalescing while the window is busy (`COALESCE_AT`, `Producer::hold`), against a reference
/// that keeps every event sent in order.
#[cfg(test)]
mod model_coalesce {
    use super::*;
    use proptest::prelude::*;
    use std::sync::Mutex;
    use std::time::Duration;

    /// A producer whose node answers each attempt as `answer` says, after the while it says,
    /// and each attempt's bytes in the order sent.
    fn faked(
        answer: impl Fn(&Bytes) -> (Duration, anyhow::Result<()>) + Send + Sync + 'static,
    ) -> (Producer, Arc<Mutex<Vec<Bytes>>>) {
        let client = Client::connect(&["tcp://127.0.0.1:1"], "tok").unwrap();
        let mut p = client.producer("s", "w");
        (p.home, p.tries) = (Some((0, 0)), Arc::new([0]));
        let sent = Arc::new(Mutex::new(vec![]));
        let (seen, answer) = (sent.clone(), Arc::new(answer));
        p.gate.lock().unwrap().answer = Some(Arc::new(move |b: Bytes| {
            seen.lock().unwrap().push(b.clone());
            let (wait, r) = answer(&b);
            Box::pin(async move {
                tokio::time::sleep(wait).await;
                r
            })
        }));
        (p, sent)
    }

    /// Why: with no linger a batch grew only while the window was full, so at 128 batches a
    /// burst of send-then-flush went as thousands of tiny batches and saturated each node's
    /// runtime thread (market-data benchmark: replay p99 18 → 76 ms, saturation 684k → 54k
    /// msg/s). While `COALESCE_AT` appends are unanswered, the burst's sends join one batch.
    #[tokio::test]
    async fn a_burst_without_linger_while_the_window_is_busy_goes_as_few_batches() {
        let (mut p, sent) = faked(|_| (Duration::from_millis(2), Ok(())));
        let n = 2000;
        for _ in 0..n {
            p.send(0, b"", b"tick");
            p.flush().await.unwrap();
        }
        p.sync().await.unwrap();
        let batches = sent.lock().unwrap().len();
        assert!(batches <= n / 20, "{n} sends went as {batches} batches");
    }

    /// An answer that waits `wait(i)` for the `i`th attempt, then acks it.
    fn timed(
        wait: impl Fn(usize) -> Duration + Send + Sync + 'static,
    ) -> (Producer, Arc<Mutex<Vec<Bytes>>>) {
        let n = std::sync::atomic::AtomicUsize::new(0);
        faked(move |_| {
            (
                wait(n.fetch_add(1, std::sync::atomic::Ordering::Relaxed)),
                Ok(()),
            )
        })
    }

    /// Why: a burst after an idle while sent its first `COALESCE_AT` flushes as batches of one
    /// each, and steady state at rate × ack time / `COALESCE_AT` events a batch (external
    /// benchmark: about 5 at 20k msg/s a producer). From the first unanswered append, only a
    /// burst's first flush goes alone: the rest join one batch, sent when it is answered.
    #[tokio::test]
    async fn a_burst_sends_its_first_flush_alone_and_the_rest_as_one_batch() {
        let (mut p, sent) = timed(|_| Duration::from_millis(100));
        for _ in 0..2 {
            for _ in 0..50 {
                p.send(0, b"", b"tick");
                p.flush().await.unwrap();
            }
            p.sync().await.unwrap();
        }
        assert_eq!(counts(&sent), vec![1, 49, 1, 49]);
    }

    /// Each event sent, by its sequence: payload and the magic of its batch.
    fn by_seq(sent: &Mutex<Vec<Bytes>>) -> BTreeMap<u64, (Vec<u8>, Vec<u8>)> {
        let mut got = BTreeMap::new();
        for b in sent.lock().unwrap().iter() {
            let batch = Batch::parse(b.clone()).unwrap();
            for (i, e) in batch.events().enumerate() {
                let seq = batch.id.first_seq + i as u64;
                got.insert(seq, (e.payload.to_vec(), b[..4].to_vec()));
            }
        }
        got
    }

    /// Why: an invalid write (a compaction key past 1,024 bytes) joined the batch held, whose
    /// encoder then refused the whole of it at its launch: a valid flush before it, already
    /// told Ok, was never sent and its outcome reported unknown, and the invalid flush was told
    /// Ok (codebase audit 2026-12-10, High). The invalid flush gets its own error, sent at once
    /// or held, and the valid one before it reaches the node.
    #[tokio::test]
    async fn an_invalid_flush_gets_its_own_error_and_the_valid_one_before_it_is_sent() {
        // (each past one of the encoder's limits: a key, a batch's bytes, its events)
        let invalid: [&dyn Fn(&mut Producer); 3] = [
            &|p| p.put(0, &[7; proto::MAX_KEY + 1], b"invalid"),
            &|p| p.send(0, b"", &vec![7; proto::MAX_BATCH_BYTES]),
            &|p| (0..=proto::MAX_EVENTS_PER_BATCH).for_each(|_| p.send(0, b"", b"")),
        ];
        for (held, invalid) in [false, true]
            .into_iter()
            .flat_map(|h| invalid.map(|i| (h, i)))
        {
            let (mut p, sent) = timed(move |i| match held && i == 0 {
                true => Duration::from_millis(200), // (the append outstanding)
                false => Duration::ZERO,
            });
            p.set_compression(false); // (a batch's bytes are its payloads')
            if held {
                p.send(0, b"", b"open");
                p.flush().await.unwrap();
            }
            p.send(0, b"", b"valid");
            p.flush().await.unwrap();
            if !held {
                p.take_oldest().await.unwrap();
                while p.gate.lock().unwrap().busy > 0 {
                    tokio::task::yield_now().await;
                }
            }
            invalid(&mut p);
            assert!(
                p.flush().await.is_err(),
                "held {held}: an invalid flush taken"
            );
            while !p.in_flight.is_empty() {
                p.take_oldest().await.unwrap();
            }
            let got: Vec<_> = by_seq(&sent).into_values().map(|e| e.0).collect();
            let want: &[&[u8]] = match held {
                true => &[b"open", b"valid"],
                false => &[b"valid"],
            };
            assert_eq!(got, want, "held {held}");
        }
    }

    /// Why: the batch held took every flush that followed it, whatever the codec, so one
    /// flushed after `set_batch_codec` went in the codec before it (codebase audit 2026-12-10,
    /// Low). A flush whose codec differs starts a batch of its own.
    #[tokio::test]
    async fn a_flush_after_the_codec_changes_goes_in_its_codec() {
        let (mut p, sent) = timed(|i| match i {
            0 => Duration::from_millis(200), // (the append outstanding)
            _ => Duration::ZERO,
        });
        p.set_compression(false);
        for z in [false, false, true] {
            match z {
                true => p.set_batch_codec(BatchCodec::Zstd),
                false => p.set_compression(false),
            }
            p.send(0, b"", b"tick");
            p.flush().await.unwrap();
        }
        p.sync().await.unwrap();
        let magics: Vec<_> = by_seq(&sent).into_values().map(|e| e.1).collect();
        let (plain, zstd) = (proto::BATCH_MAGIC, proto::BATCH_MAGIC_ZSTD);
        assert_eq!(magics, [&plain[..], plain, zstd]);
    }

    /// The events of each batch sent, in the order sent.
    fn counts(sent: &Mutex<Vec<Bytes>>) -> Vec<u32> {
        let sent = sent.lock().unwrap();
        sent.iter()
            .map(|b| Batch::parse(b.clone()).unwrap().count)
            .collect()
    }

    /// Why: a node keeps the first copy of a dedup id that reaches it, and batches in flight
    /// reach it in any order: a flush that repeats an id in flight waits for them all and goes
    /// alone, busy window or not, never joining the batch held.
    #[tokio::test]
    async fn a_flush_repeating_an_id_in_flight_is_never_held() {
        let (mut p, sent) = timed(|_| Duration::from_millis(300));
        for i in 0..COALESCE_AT {
            p.send(0, format!("id-{i}").as_bytes(), b"x");
            p.flush().await.unwrap();
        }
        let t0 = crate::clock::now();
        p.send(0, b"id-0", b"x");
        p.flush().await.unwrap();
        assert!(
            crate::clock::now() - t0 >= Duration::from_millis(200),
            "it waited for the window to drain"
        );
        assert_eq!(p.in_flight(), 1);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            counts(&sent),
            vec![1; COALESCE_AT + 1],
            "it went as a batch of its own"
        );
    }

    /// Why: a batch held stays within the batch limits, counted as `push` counts events (14
    /// bytes, the key and the payload): one more event, or one more byte, starts a new batch.
    #[tokio::test]
    async fn a_batch_held_fills_to_the_batch_limits_exactly() {
        // (events and bytes: 4,096 of 1 byte; and 32 of exactly a 32nd of 1 MiB with ids of
        // 1,024 bytes, which a 33rd would fit if the ids were not counted)
        for (events, payload, key) in [
            (MAX_BATCH_EVENTS, 1, 0),
            (32, MAX_BATCH_BYTES / 32 - 14 - 1024, 1024),
        ] {
            let (mut p, sent) = timed(|i| match i < COALESCE_AT {
                true => Duration::from_millis(500),
                false => Duration::ZERO,
            });
            p.set_compression(false);
            for _ in 0..COALESCE_AT {
                p.send(0, b"", b"x");
                p.flush().await.unwrap();
            }
            for i in 0..events + 1 {
                let mut id = format!("{i:04}").into_bytes();
                id.resize(key.max(id.len()) * usize::from(key > 0), b'.');
                p.send(0, &id, &vec![7; payload]);
                p.flush().await.unwrap();
            }
            p.sync().await.unwrap();
            let held: Vec<u32> = counts(&sent)[COALESCE_AT..].to_vec();
            assert_eq!(
                held,
                vec![events as u32, 1],
                "{events} events of {payload} bytes"
            );
        }
    }

    /// Why: the window's bytes bound counts what a flush adds: one that fits it exactly goes
    /// at once, and the batches it counts are not the riders.
    #[tokio::test]
    async fn the_window_counts_bytes_to_its_bound_and_batches_not_riders() {
        let (mut p, _sent) = timed(|i| match i < COALESCE_AT {
            true => Duration::from_millis(400),
            false => Duration::from_secs(600),
        });
        p.set_compression(false);
        for _ in 0..COALESCE_AT {
            p.send(0, b"", b"x");
            p.flush().await.unwrap();
        }
        // (a batch held and 149 riders behind it: the window's count is COALESCE_AT + 1 batches)
        for _ in 0..150 {
            p.send(0, b"", b"y");
            p.flush().await.unwrap();
        }
        assert_eq!((p.in_flight(), p.riders), (COALESCE_AT + 150, 149));
        // (the first answered, the batch held sent, unanswered: below COALESCE_AT, a flush goes
        // directly, past 158 in flight of which 149 riders, taking none of their outcomes)
        tokio::time::sleep(Duration::from_millis(600)).await;
        p.send(0, b"", b"z");
        p.flush().await.unwrap();
        assert_eq!(p.in_flight(), COALESCE_AT + 151);
        // (to the bytes' bound exactly: no wait)
        let room = MAX_IN_FLIGHT_BYTES - p.flying_bytes;
        let fill = |p: &mut Producer, raw: usize| p.send(0, b"", &vec![1; raw - 14]);
        for _ in 0..(room - 1) / MAX_BATCH_BYTES {
            fill(&mut p, MAX_BATCH_BYTES);
            p.flush().await.unwrap();
        }
        let last = MAX_IN_FLIGHT_BYTES - p.flying_bytes;
        p.send(0, b"", &vec![1; last.min(MAX_BATCH_BYTES) - 14]);
        let went = tokio::time::timeout(Duration::from_secs(5), p.flush()).await;
        assert!(
            went.is_ok(),
            "a flush that fits the bytes' bound exactly waited"
        );
        assert_eq!(p.flying_bytes, MAX_IN_FLIGHT_BYTES);
    }

    /// Why: the batch held goes when fewer than `COALESCE_AT` appends are unanswered, not
    /// before: with `COALESCE_AT` + 1 unanswered, one answer leaves `COALESCE_AT`, and it stays held.
    #[tokio::test]
    async fn the_batch_held_goes_below_coalesce_at_and_not_at_it() {
        let (mut p, sent) = timed(|i| match i {
            0 => Duration::from_millis(100),
            _ => Duration::from_secs(600),
        });
        p.set_compression(false);
        for _ in 0..COALESCE_AT {
            p.send(0, b"", b"x");
            p.flush().await.unwrap();
        }
        // (two events of half a batch fill one held; a third sends it, one more unanswered, and
        // starts the next)
        for _ in 0..3 {
            p.send(0, b"", &vec![2; MAX_BATCH_BYTES / 2 - 14]);
            p.flush().await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert_eq!(
            sent.lock().unwrap().len(),
            COALESCE_AT + 1,
            "the second held went at COALESCE_AT unanswered"
        );
    }

    /// Why: coalescing must not add latency at low load: a flush while fewer than
    /// `COALESCE_AT` appends are unanswered sends its batch at once, as its own batch, and one
    /// with the window idle too.
    #[tokio::test]
    async fn a_flush_below_coalesce_at_goes_at_once() {
        let (mut p, sent) = faked(|_| (Duration::from_secs(600), Ok(())));
        for i in 0..COALESCE_AT {
            p.send(0, b"", b"tick");
            p.flush().await.unwrap();
            for _ in 0..5000 {
                if sent.lock().unwrap().len() > i {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            assert_eq!((sent.lock().unwrap().len(), p.in_flight()), (i + 1, i + 1));
        }
    }

    /// Why: each flush keeps its own outcome when its events joined the batch held: an
    /// application that sends a refused event again must know which were refused. Told oldest
    /// first, the batch's first flush is refused and each that joined it is told refused past
    /// it (none acked); a merged batch acked acks each of them.
    #[tokio::test]
    async fn each_flush_of_a_merged_batch_is_told_its_outcome() {
        for refuse in [false, true] {
            let n = std::sync::atomic::AtomicUsize::new(0);
            let (mut p, sent) = faked(move |_| {
                match n.fetch_add(1, std::sync::atomic::Ordering::Relaxed) < COALESCE_AT {
                    true => (Duration::from_millis(300), Ok(())),
                    false if refuse => (Duration::ZERO, refused_with(proto::AckStatus::Rejected)),
                    false => (Duration::ZERO, Ok(())),
                }
            });
            let flushes = 20;
            for i in 0..flushes {
                p.send(0, b"", &[i as u8]);
                p.flush().await.unwrap();
            }
            assert_eq!(p.in_flight(), flushes);
            let (mut acked, mut refused) = (0, 0);
            while p.in_flight() > 0 {
                let before = p.in_flight();
                let r = p.sync().await;
                let popped = before - p.in_flight();
                match r {
                    Ok(()) => acked += popped,
                    Err(e) if e.append_refused() => {
                        (acked, refused) = (acked + popped - 1, refused + 1)
                    }
                    Err(e) => panic!("refuse {refuse}: {e:#}"),
                }
            }
            let want = match refuse {
                true => (COALESCE_AT, flushes - COALESCE_AT),
                false => (flushes, 0),
            };
            assert_eq!((acked, refused), want, "refuse {refuse}");
            assert_eq!(
                sent.lock().unwrap().len(),
                COALESCE_AT + 1,
                "refuse {refuse}"
            );
        }
    }

    /// Why: a batch's identity is (writer, epoch, first_seq) and a retry must be its very
    /// bytes, or a node takes it for a conflict or stores it twice. Against a reference that
    /// keeps every event sent in order: the batches sent, merged or not, cover the events
    /// exactly once in order, in contiguous sequence ranges; every attempt of a range is
    /// byte-identical; each fits the batch limits. The node answers each attempt after a
    /// random while, sometimes with a lost answer (the batch is sent again in its place).
    #[test]
    fn merged_batches_keep_identity_and_order_across_retries() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let sends = prop::collection::vec((1usize..4, prop::bool::weighted(0.02)), 100..600);
        proptest!(ProptestConfig::with_cases(12), |(sends in sends, seed in any::<u64>(), zstd in any::<bool>())| {
            rt.block_on(async {
                // (each attempt's wait and loss from the seed and the attempt's number)
                let tries = std::sync::atomic::AtomicU64::new(seed);
                let (mut p, sent) = faked(move |_| {
                    let roll = tries.fetch_add(0x9E37_79B9_7F4A_7C15, std::sync::atomic::Ordering::Relaxed);
                    let r = match roll % 8 {
                        0 => Err(anyhow::anyhow!("an answer lost")),
                        _ => Ok(()),
                    };
                    (Duration::from_micros(roll % 3000), r)
                });
                p.set_compression(zstd);
                let mut want: Vec<Vec<u8>> = vec![];
                for (k, big) in sends {
                    for _ in 0..k {
                        let mut payload = (want.len() as u32).to_le_bytes().to_vec();
                        if big {
                            payload.resize(300 << 10, 7);
                        }
                        p.send(0, b"", &payload);
                        want.push(payload);
                    }
                    while let Err(e) = p.flush().await {
                        prop_assert!(e.still_in_flight(), "{e:#}");
                    }
                }
                while let Err(e) = p.sync().await {
                    prop_assert!(e.still_in_flight(), "{e:#}");
                }
                let mut by_first = BTreeMap::new();
                for b in sent.lock().unwrap().iter() {
                    let batch = Batch::parse(b.clone()).unwrap();
                    prop_assert_eq!(&batch.id.log, &p.log);
                    prop_assert!(batch.count as usize <= MAX_BATCH_EVENTS);
                    prop_assert!(b.len() <= MAX_BATCH_BYTES + MAX_BATCH_BYTES / 8);
                    match by_first.get(&batch.id.first_seq) {
                        Some(old) => prop_assert_eq!(old, b, "a batch sent again with other bytes"),
                        None => _ = by_first.insert(batch.id.first_seq, b.clone()),
                    }
                }
                let (mut got, mut next) = (vec![], 0);
                while let Some(b) = by_first.remove(&next) {
                    let batch = Batch::parse(b).unwrap();
                    got.extend(batch.events().map(|e| e.payload.to_vec()));
                    next = batch.end_seq();
                }
                prop_assert!(by_first.is_empty(), "batches overlap others or lie past the events");
                prop_assert_eq!(got.len(), want.len());
                prop_assert!(got == want, "the events differ");
                Ok(())
            })?;
        });
    }
}

/// The producer's rules for batches in flight past a failure, against the Pipeline model's
/// (crates/models/src/client.rs: `oldest_first`, `fails_younger`, `unsure`), each by the step
/// that breaks it.
#[cfg(test)]
mod model_refusals {
    use super::*;

    /// Why (oldest_first): a batch whose outcome is unknown at its append deadline may not be
    /// stored. Sent again behind the younger ones, a younger ack was told before its refusal
    /// left that ack past a gap no batch fills: acked, never read
    /// (MC_pipeline_refusals_any_order). It is sent again in its place, the oldest still, and
    /// no ack after it is told before it settles.
    #[tokio::test]
    async fn an_unknown_outcome_is_sent_again_in_its_place_and_no_ack_after_it_is_told() {
        let mut client = Client::connect(&["tcp://127.0.0.1:1"], "tok").unwrap();
        client
            .set_append_deadline(std::time::Duration::from_millis(50))
            .unwrap();
        let mut p = client.producer("s", "w");
        p.send(0, b"", b"x");
        p.flush().await.unwrap();
        p.fly_as(vec![], b"younger", false, Ok(()));
        let e = p.sync().await.unwrap_err();
        assert!(e.still_in_flight(), "{e:#}");
        assert_eq!(p.in_flight(), 2, "nothing told past it");
        assert!(p.in_flight[0].retried && p.in_flight[1].bytes == b"younger"[..]);
    }

    /// Why (fails_younger): batches of the epoch younger than a refused one lie past its gap,
    /// stored or not: told acked, they would never be read (MC_pipeline_refused). They are
    /// told refused, whatever their acks said.
    #[tokio::test]
    async fn past_a_refused_batch_the_younger_of_its_epoch_are_told_refused() {
        let mut p = Client::connect(&["tcp://127.0.0.1:1"], "tok")
            .unwrap()
            .producer("s", "w");
        let epoch = p.log.epoch;
        p.fly_as(
            vec![],
            b"a",
            false,
            refused_with(proto::AckStatus::Rejected),
        );
        p.fly_as(vec![], b"b", false, Ok(()));
        p.fly_as(vec![], b"c", false, Err(anyhow::anyhow!("outcome unknown")));
        for i in 0..3 {
            let e = p.sync().await.unwrap_err();
            assert!(e.append_refused(), "batch {i}: {e:#}");
        }
        assert!(p.log.epoch != epoch && p.next_seq == 0 && p.in_flight() == 0);
    }

    /// Why (unsure): a batch sent again after its outcome was unknown, then refused, may be
    /// stored by an attempt before: told refused, its events sent again were a second copy
    /// (MC_pipeline_refused_after_unknown). It is told the outcome unknown, and past it its
    /// epoch may hold a gap: the producer goes on in a new epoch, and the younger of the old
    /// one are told the outcome unknown too.
    #[tokio::test]
    async fn a_refused_batch_sent_again_and_the_younger_are_told_the_outcome_unknown() {
        let mut p = Client::connect(&["tcp://127.0.0.1:1"], "tok")
            .unwrap()
            .producer("s", "w");
        let epoch = p.log.epoch;
        p.fly_as(vec![], b"a", true, refused_with(proto::AckStatus::Rejected));
        p.fly_as(vec![], b"b", false, Ok(()));
        for i in 0..2 {
            let e = p.sync().await.unwrap_err();
            assert!(
                e.outcome_unknown() && !e.append_refused(),
                "batch {i}: {e:#}"
            );
            // (said as such: the caller is told it is not sent again)
            assert!(
                format!("{e:#}").contains("outcome unknown, not sent again"),
                "{e:#}"
            );
        }
        assert_ne!(p.log.epoch, epoch);
    }
}

/// Outcomes that never settle by being sent again end the batch: sent in place, they were sent
/// for good, each wait at once.
#[cfg(test)]
mod model_final {
    use super::*;

    /// Why: a node of a peer protocol no release kept was sent nothing, and says so to every
    /// attempt: sent again in its place, the batch was sent again at every wait for good. It
    /// ends its epoch as a refusal does (nothing stored), or as an outcome unknown when an
    /// attempt before it was unknown.
    #[tokio::test]
    async fn a_node_of_an_older_protocol_ends_the_batch() {
        let client = Client::connect(&["tcp://127.0.0.1:1"], "tok").unwrap();
        for retried in [false, true] {
            let mut p = client.producer("s", "w");
            let epoch = p.log.epoch;
            let old = Err(anyhow::Error::new(proto::OldProtocol(3)));
            p.fly_as(vec![], b"a", retried, old);
            p.fly_as(vec![], b"b", false, Ok(()));
            for i in 0..2 {
                let e = Error(p.take_oldest().await.unwrap_err());
                assert!(
                    !e.still_in_flight() && e.outcome_unknown() == retried,
                    "{retried} {i}: {e:#}"
                );
            }
            assert!(p.in_flight() == 0 && p.log.epoch != epoch);
        }
    }

    /// Why: a task that panicked did what it did: the batch may be stored, and past it the epoch
    /// may hold a gap. Popped as it was, the younger of the epoch were acked past it.
    #[tokio::test]
    async fn a_task_that_panicked_ends_its_epoch_of_an_outcome_unknown() {
        let mut p = Client::connect(&["tcp://127.0.0.1:1"], "tok")
            .unwrap()
            .producer("s", "w");
        let epoch = p.log.epoch;
        p.fly(
            vec![],
            b"a",
            false,
            tokio::spawn(async { panic!("an append task") }),
        );
        p.fly_as(vec![], b"b", false, Ok(()));
        for i in 0..2 {
            let e = Error(p.take_oldest().await.unwrap_err());
            assert!(e.outcome_unknown(), "{i}: {e:#}");
        }
        assert_ne!(p.log.epoch, epoch);
    }
}

/// What a producer holds goes with it.
#[cfg(test)]
mod model_drop {
    use super::*;

    /// Why: a batch in flight is an append retried until it settles; a producer dropped (its
    /// application gave up on it) left those running, holding connections and memory for the
    /// append deadline each.
    #[tokio::test]
    async fn a_producer_dropped_ends_its_appends() {
        let mut p = Client::connect(&["tcp://127.0.0.1:1"], "tok")
            .unwrap()
            .producer("s", "w");
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        p.fly(
            vec![],
            b"a",
            false,
            tokio::spawn(async move {
                let _held = tx;
                std::future::pending::<anyhow::Result<()>>().await
            }),
        );
        drop(p);
        let ended = tokio::time::timeout(std::time::Duration::from_secs(5), rx).await;
        assert!(ended.is_ok_and(|r| r.is_err()), "the append still runs");
    }

    /// Why: told still in flight, the caller is told what it is.
    #[test]
    fn still_in_flight_says_so() {
        assert_eq!(
            StillInFlight.to_string(),
            "append outcome unknown so far, sent again"
        );
    }

    /// Why: the window's bytes are a bound, 8 MiB in flight at most: a batch that brings them
    /// to exactly 8 MiB goes, one past it waits.
    #[tokio::test]
    async fn a_batch_that_fills_the_window_s_bytes_exactly_goes() {
        let mut client = Client::connect(&["tcp://127.0.0.1:1"], "tok").unwrap();
        client
            .set_append_deadline(std::time::Duration::from_secs(600))
            .unwrap();
        let mut p = client.producer("s", "w");
        p.set_compression(false);
        p.fly(vec![], b"x", false, tokio::spawn(std::future::pending()));
        // (one byte in flight: the next batch fills the rest of 8 MiB, to the byte)
        let enc = |p: &Producer, n: usize| {
            Batch::encode_keyed(&p.log, p.next_seq, &[(0, &b""[..], &vec![7u8; n][..])])
                .unwrap()
                .len()
        };
        let over = enc(&p, 0);
        let n = MAX_IN_FLIGHT_BYTES - 1 - over;
        assert_eq!(enc(&p, n) + 1, MAX_IN_FLIGHT_BYTES);
        p.send(0, b"", &vec![7; n]);
        let t = std::time::Duration::from_secs(10);
        assert!(
            tokio::time::timeout(t, p.flush())
                .await
                .is_ok_and(|r| r.is_ok()),
            "exactly full"
        );
        p.send(0, b"", b"y");
        let t = std::time::Duration::from_millis(50);
        assert!(
            tokio::time::timeout(t, p.flush()).await.is_err(),
            "one byte past it waits"
        );
    }
}

/// A `flush` or `sync` dropped while it waits (a timeout, a `select!`) leaves the producer as
/// it was: what it took is taken again, nothing counted twice nor lost.
#[cfg(test)]
mod model_cancel {
    use super::*;

    /// A node that takes connections and answers nothing.
    async fn silent() -> (String, tokio::task::JoinHandle<()>) {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = format!("tcp://{}", l.local_addr().unwrap());
        let keep = tokio::spawn(async move {
            let mut held = vec![];
            while let Ok((c, _)) = l.accept().await {
                held.push(c);
            }
        });
        (at, keep)
    }

    /// Why: a batch whose outcome was unknown is sent again in its place; asking where its
    /// stream is first (its home moved) awaits a node. Dropped there, the front batch kept the
    /// append it had finished, and the next wait polled a finished task: a panic.
    #[tokio::test]
    async fn a_wait_dropped_while_its_batch_is_sent_again_is_taken_again() {
        let (at, _keep) = silent().await;
        let mut client = Client::connect(&[at], "tok").unwrap();
        client
            .set_append_deadline(std::time::Duration::from_secs(600))
            .unwrap();
        let mut p = client.producer("s", "w");
        p.fly_as(
            vec![7],
            b"a",
            false,
            Err(anyhow::anyhow!("outcome unknown")),
        );
        p.moved.store(true, std::sync::atomic::Ordering::Release);
        let short = std::time::Duration::from_millis(20);
        assert!(
            tokio::time::timeout(short, p.take_oldest()).await.is_err(),
            "it waits"
        );
        let again = tokio::time::timeout(std::time::Duration::from_secs(10), p.take_oldest()).await;
        assert!(again.is_ok_and(|r| r.is_err_and(|e| e.is::<StillInFlight>())));
        assert!(p.in_flight() == 1 && p.flying.contains(&7));
    }

    /// Why: a flush dropped while it asks where its stream is had counted its batch's bytes
    /// and ids in flight, and sent nothing: the window lost them for good.
    #[tokio::test]
    async fn a_flush_dropped_before_its_batch_went_counts_nothing_in_flight() {
        let (at, _keep) = silent().await;
        let client = Client::connect(&[at], "tok").unwrap();
        let mut p = client.producer("s", "w");
        p.send(0, b"id", b"x");
        let short = std::time::Duration::from_millis(20);
        assert!(
            tokio::time::timeout(short, p.flush()).await.is_err(),
            "it asks a node"
        );
        assert_eq!((p.in_flight(), p.flying_bytes, p.flying.len()), (0, 0, 0));
    }
}

#[cfg(test)]
mod model_send_order {
    use super::*;
    use crate::proto::{Ack, AckStatus, Frame, Member};
    use tokio::io::AsyncWriteExt;

    /// A node that acks every append after `delay`, and records the first sequence of each
    /// batch in the order the batches came, frame by frame.
    async fn recording(delay: std::time::Duration) -> (String, Arc<parking_lot::Mutex<Vec<u64>>>) {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        let got = Arc::new(parking_lot::Mutex::new(vec![]));
        let g = got.clone();
        tokio::spawn(async move {
            while let Ok((c, _)) = l.accept().await {
                let g = g.clone();
                tokio::spawn(async move {
                    let (mut r, w) = c.into_split();
                    let w = Arc::new(tokio::sync::Mutex::new(w));
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut r, &mut buf).await {
                        let out = match f.kind {
                            Kind::Hello => Frame::new(
                                Kind::Hello,
                                f.req_id,
                                crate::proto::PEER_PROTOCOL.to_le_bytes().to_vec().into(),
                            ),
                            Kind::Append | Kind::AppendMany => {
                                let parts = match f.kind {
                                    Kind::Append => vec![f.body.clone()],
                                    _ => proto::decode_append_many(f.body.clone()).unwrap(),
                                };
                                let mut acks = vec![];
                                for p in parts {
                                    let (_, batch) = proto::decode_append(p).unwrap();
                                    let seq = Batch::parse(batch.clone()).unwrap().id.first_seq;
                                    g.lock().push(seq);
                                    acks.push(Ack {
                                        status: AckStatus::Ok,
                                        copies: 1,
                                        nodes: 1,
                                        crc: proto::ack_crc(proto::batch_ident(&batch)),
                                    });
                                }
                                let (w, id) = (w.clone(), f.req_id);
                                // (answered later, off the reading: the window stays busy)
                                tokio::spawn(async move {
                                    tokio::time::sleep(delay).await;
                                    let mut b = bytes::BytesMut::new();
                                    let body = match acks.len() {
                                        1 => acks[0].encode(),
                                        _ => proto::encode_acks(&acks),
                                    };
                                    Frame::new(Kind::Ack, id, body).encode_into(&mut b);
                                    let _ = w.lock().await.write_all(&b).await;
                                });
                                continue;
                            }
                            _ => {
                                let m = Member {
                                    id: 0,
                                    domain: String::new(),
                                    addr: String::new(),
                                };
                                let r = ControlResp::Nodes {
                                    nodes: vec![m],
                                    dedup: None,
                                };
                                let body = serde_json::to_vec(&r).unwrap();
                                Frame::new(Kind::ControlResp, f.req_id, body.into())
                            }
                        };
                        let mut b = bytes::BytesMut::new();
                        out.encode_into(&mut b);
                        if w.lock().await.write_all(&b).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        (addr, got)
    }

    /// Why: each batch's append was a task of its own, which joined its connection's frame when
    /// it ran: on a runtime of several threads a writer's batches left out of sequence (25-34%
    /// of them at 128 in flight), and every node then held its log out of order, which sends a
    /// seek by time to its stream's end and a live feed back to the store. The reference: the
    /// sequence order the producer gave them.
    /// Answered at once, the window has room and each flush goes as it comes; answered after
    /// 2 ms, batches are held while 8 are unanswered and let go as answers come.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_writers_batches_reach_the_node_in_sequence_order() {
        for ms in [0, 2] {
            in_order(std::time::Duration::from_millis(ms)).await;
        }
    }

    async fn in_order(delay: std::time::Duration) {
        let (addr, got) = recording(delay).await;
        let client = Client::connect(&[addr.as_str()], "tok").unwrap();
        let mut p = client.producer("s", "w");
        p.set_compression(false);
        for i in 0..2000u64 {
            p.send(i, b"", b"x");
            p.flush().await.unwrap();
        }
        p.sync().await.unwrap();
        let got = got.lock().clone();
        let out: Vec<_> = got.windows(2).filter(|w| w[1] <= w[0]).collect();
        assert!(
            out.is_empty(),
            "{} of {} batches behind an earlier one: {out:?}",
            out.len(),
            got.len()
        );
        assert!(got.len() > 1, "{got:?}");
    }
}
