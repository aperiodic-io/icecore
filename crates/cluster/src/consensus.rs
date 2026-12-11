//! The control plane's log, replicated: `control::State` on every node, changed by `Command`s
//! that a majority of the nodes hold on disk before any is applied. The protocol is Raft as
//! `openraft` 0.10.1 implements it (results/control.md says why that library); this module is
//! what the library asks an application for, and what a node asks of the log:
//!
//! - `Log`: a node's durable log and vote, backed by `redb` (`state.redb`).
//! - `Machine`: `State` applied in log order, and its snapshots, in the same `redb` store.
//! - `Peer`: the library's calls to another node, each a message over the node's `Wire`.
//! - `Consensus`: propose a command, confirm this node's copy (KeyLease).
//!
//! Invariants, as for a stream's log:
//! - **An answer means durable.** Every vote, entry, truncation, purge, and snapshot commits an
//!   ACID `redb` transaction (`Durability::Immediate`, synced to disk) before the node answers.
//! - **Formats are versioned**: `FORMAT` in the `meta` table (format 1 `log`/`snapshot` files
//!   are refused loudly), `WIRE` before a message.
//!
//! The voters are the configuration's. A node that finds its directory empty is not one
//! until a leader has seen it hold the log and promoted it (WipedVoter, `Consensus::settle`
//! and `Consensus::rejoin_local`), unless every other node is as new as it is: then the
//! cluster starts for the first time. Adding or replacing a node will need the same
//! `add_learner` and `change_membership`, the new node's address known to the `Wire` of every
//! other, and `open` taking the voters from the log.

use crate::control::{Command, Edition, PlaneOf, StateOf, Tenancy};
#[cfg(test)]
use crate::control::{Plane, State};
use anyhow::{Context, bail};
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::{Stream, StreamExt};
use openraft::alias::{EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf};
use openraft::entry::RaftEntry;
use openraft::errors::{
    ClientWriteError, RPCError, RaftError, ReplicationClosed, StreamingError, Unreachable,
};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, ReadPolicy, SnapshotResponse, StreamAppendError,
    StreamAppendResult, TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::storage::{
    EntryResponder, IOFlushed, LogState, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder,
    RaftStateMachine, Snapshot, SnapshotMeta,
};
use openraft::{
    ChangeMembers, EntryPayload, OptionalSend, Raft, SnapshotPolicy, StoredMembership, TryAsRef,
};
use parking_lot::Mutex;
use redb::{ReadableDatabase, ReadableTable, TableDefinition};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// The format of the control-plane store (`state.redb`), stored in `meta["format"]`.
/// (1: custom framed `log` and `snapshot` files, refused loudly. 3: a store marked
/// `meta["rejoin"]`, the node found its directory empty and is no voter yet; a node of format
/// 2 refuses it rather than start it as a voter. Every other store is format 2, which both
/// read, so a node that has rejoined can be rolled back.)
pub const FORMAT: u8 = 3;
/// The format of a message between nodes: its first byte. (2: a snapshot's state follows
/// its message as it is, where 1 had it inside, a JSON array of numbers four times its size.
/// 3: `Probe`, `Rejoin` and `Clear`. 4: `Transfer`.)
pub const WIRE: u8 = 4;
// (a snapshot's message is a frame: the largest state, and room for the rest of it)
const _: () = assert!(crate::control::MAX_STATE_BYTES + (1 << 20) <= crate::proto::MAX_FRAME_BYTES);

const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
const ENTRIES: TableDefinition<u64, &[u8]> = TableDefinition::new("entries");

/// A snapshot of the state is taken every this many entries, and the log before it dropped.
const SNAPSHOT_EVERY: u64 = if cfg!(test) { 8 } else { 1024 };
/// How long a follower has to take a snapshot: the state is at most `MAX_STATE_BYTES`, in one
/// message on the peers' connection.
const SNAPSHOT_MS: u64 = 30_000;
/// How long a proposal or a confirmation looks for a leader that answers.
pub(crate) const PATIENCE: Duration = Duration::from_secs(5);
/// A node rejoining asks its peers again after this.
const RETRY: Duration = Duration::from_millis(200);

pub struct Config {
    /// This node.
    pub id: u64,
    /// Its durable log and vote live under here.
    pub dir: PathBuf,
    /// Every node of the cluster, this one included.
    pub voters: Vec<u64>,
    pub heartbeat_ms: u64,
    /// An election timeout is drawn from this range. A follower stands for election after the
    /// leader's lease (the range's end) and then this: a dead leader is replaced in two to
    /// three times the range's end.
    pub election_ms: (u64, u64),
    /// Tests: every commit to `state.redb` waits for this lock first (a disk slow under load).
    pub hold_commit: Option<Arc<std::sync::Mutex<()>>>,
}

impl Default for Config {
    fn default() -> Config {
        Config {
            id: 0,
            dir: PathBuf::new(),
            voters: Vec::new(),
            heartbeat_ms: icecore_node::node::control_heartbeat_ms(),
            election_ms: icecore_node::node::control_election_ms(),
            hold_commit: None,
        }
    }
}

/// One request to a peer and its answer: the node gives this (its peer connections).
pub trait Wire: Send + Sync + 'static {
    /// `within`: how long the answer may take, None the peers' own timeout. (The library's
    /// messages are given the library's deadlines, a vote answered once committed; a command
    /// forwarded to the leader once it is committed, which a slow disk makes longer than the
    /// peer timeout: `Consensus::ask`.)
    fn send(
        &self,
        to: u64,
        msg: Bytes,
        within: Option<Duration>,
    ) -> BoxFuture<'static, anyhow::Result<Bytes>>;
}

openraft::declare_raft_types!(
    /// The library's types here: a `Command` an entry, its refusal the answer, a node an id.
    Types: D = Command, R = Result<(), String>, Node = ()
);

/// What the library is told: this node's timeouts, a snapshot every `SNAPSHOT_EVERY` entries
/// with as many kept and purged at a time, and `SNAPSHOT_MS` to take one.
fn library_config(cfg: &Config) -> openraft::Config {
    openraft::Config {
        heartbeat_interval: cfg.heartbeat_ms,
        election_timeout_min: cfg.election_ms.0,
        election_timeout_max: cfg.election_ms.1,
        snapshot_policy: SnapshotPolicy::LogsSinceLast(SNAPSHOT_EVERY),
        max_in_snapshot_log_to_keep: SNAPSHOT_EVERY,
        purge_batch_size: SNAPSHOT_EVERY,
        // (the library gives a snapshot 200 ms: a state of megabytes is sent, decoded,
        // written and synced in that, or sent whole again and again)
        install_snapshot_timeout: SNAPSHOT_MS,
        ..Default::default()
    }
}

/// Opens (or atomically initializes) `dir/state.redb` and verifies its `FORMAT` version.
/// Refuses format-1 (`log`/`snapshot`) directories loudly rather than silently starting empty.
fn open_db(dir: &Path) -> anyhow::Result<Arc<redb::Database>> {
    let path = dir.join("state.redb");
    if !path.exists() {
        if dir.join("log").exists() || dir.join("snapshot").exists() {
            bail!(
                "{}: control-plane format 1 files found, expected format {FORMAT}",
                dir.display()
            );
        }
        std::fs::create_dir_all(dir)?;
        let tmp = dir.join("state.redb.tmp");
        let _ = std::fs::remove_file(&tmp);
        {
            let db = redb::Database::create(&tmp)?;
            let tx = db.begin_write()?;
            tx.open_table(META)?.insert("format", [2u8].as_slice())?;
            let _ = tx.open_table(ENTRIES)?;
            tx.commit()?;
        }
        std::fs::rename(&tmp, &path)?;
        File::open(dir)?.sync_all()?;
    }
    let db = redb::Database::open(&path).with_context(|| format!("{}", path.display()))?;
    let tx = db.begin_read()?;
    let meta = tx.open_table(META)?;
    let format = meta.get("format")?.map(|g| g.value().to_vec());
    drop(meta);
    drop(tx);
    anyhow::ensure!(
        format == Some(vec![FORMAT]) || format == Some(vec![2]),
        "{}: not a control-plane store of format {FORMAT}",
        path.display()
    );
    Ok(Arc::new(db))
}

/// Whether the node found its directory empty and is not a voter yet (`meta["rejoin"]`).
fn rejoining(db: &redb::Database) -> anyhow::Result<bool> {
    Ok(db.begin_read()?.open_table(META)?.get("rejoin")?.is_some())
}

fn set_rejoining(db: &redb::Database, on: bool) -> anyhow::Result<()> {
    let tx = db.begin_write()?;
    {
        let mut meta = tx.open_table(META)?;
        match on {
            true => drop(meta.insert("rejoin", [1u8].as_slice())?),
            false => drop(meta.remove("rejoin")?),
        }
        let format = if on { FORMAT } else { 2 };
        meta.insert("format", [format].as_slice())?;
    }
    Ok(tx.commit()?)
}

/// The commits of the library's log and vote under way, and since when the oldest: what
/// `Consensus::diagnosis` says the library waits for. One `Waiting` a commit, ended when it
/// is dropped (a commit's future dropped too).
#[derive(Default)]
struct Commits(Mutex<(u64, BTreeMap<u64, std::time::Instant>)>);

/// A commit under way: its number among them, ended when dropped.
struct Waiting(Arc<Commits>, u64);

impl Commits {
    fn start(self: &Arc<Self>) -> Waiting {
        let mut c = self.0.lock();
        let n = c.0;
        c.0 += 1;
        c.1.insert(n, crate::clock::now());
        Waiting(self.clone(), n)
    }

    /// The start of the oldest still under way (each start is no earlier than the one before).
    fn since(&self) -> Option<std::time::Instant> {
        self.0.lock().1.values().next().copied()
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        self.0.0.lock().1.remove(&self.1);
    }
}

/// A node's log and vote: in memory for the library to read, and every change committed to
/// `state.redb` before the library is told it is done.
#[derive(Clone)]
struct Log(Arc<Mutex<LogInner>>);

struct LogInner {
    db: Arc<redb::Database>,
    hold: Option<Arc<std::sync::Mutex<()>>>,
    vote: Option<VoteOf<Types>>,
    purged: Option<LogIdOf<Types>>,
    entries: BTreeMap<u64, EntryOf<Types>>,
    /// Since when the library has waited for a commit of the log or the vote (`commit`), if it
    /// does: it waits for it before anything else, an election's timer too (`diagnosis`).
    committing: Arc<Commits>,
}

impl Log {
    fn open(db: Arc<redb::Database>) -> anyhow::Result<Log> {
        let tx = db.begin_read()?;
        let meta = tx.open_table(META)?;
        let vote = match meta.get("vote")? {
            Some(v) => Some(serde_json::from_slice(v.value()).context("vote in control store")?),
            None => None,
        };
        let purged = match meta.get("purged")? {
            Some(v) => Some(serde_json::from_slice(v.value()).context("purged in control store")?),
            None => None,
        };
        let mut entries = BTreeMap::new();
        for row in tx.open_table(ENTRIES)?.iter()? {
            let (k, v) = row?;
            let entry: EntryOf<Types> =
                serde_json::from_slice(v.value()).context("entry in control store")?;
            entries.insert(k.value(), entry);
        }
        Ok(Log(Arc::new(Mutex::new(LogInner {
            db,
            hold: None,
            vote,
            purged,
            entries,
            committing: Arc::default(),
        }))))
    }
}

impl RaftLogReader<Types> for Log {
    async fn try_get_log_entries<R>(&mut self, range: R) -> io::Result<Vec<EntryOf<Types>>>
    where
        R: std::ops::RangeBounds<u64> + Clone + std::fmt::Debug + OptionalSend,
    {
        Ok(self
            .0
            .lock()
            .entries
            .range(range)
            .map(|(_, e)| e.clone())
            .collect())
    }

    async fn read_vote(&mut self) -> io::Result<Option<VoteOf<Types>>> {
        Ok(self.0.lock().vote)
    }
}

impl RaftLogStorage<Types> for Log {
    type LogReader = Log;

    async fn get_log_state(&mut self) -> io::Result<LogState<Types>> {
        let log = self.0.lock();
        let last = log.entries.values().next_back().map(|e| e.log_id);
        Ok(LogState {
            last_purged_log_id: log.purged,
            last_log_id: last.or(log.purged),
        })
    }

    async fn get_log_reader(&mut self) -> Log {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<Types>) -> io::Result<()> {
        let bytes = serde_json::to_vec(vote)?;
        self.commit(move |tx| {
            let mut meta = tx.open_table(META).map_err(io::Error::other)?;
            meta.insert("vote", bytes.as_slice())
                .map_err(io::Error::other)?;
            Ok(())
        })
        .await?;
        self.0.lock().vote = Some(*vote);
        Ok(())
    }

    async fn append<I>(&mut self, entries: I, flushed: IOFlushed<Types>) -> io::Result<()>
    where
        I: IntoIterator<Item = EntryOf<Types>> + OptionalSend,
    {
        let batch: Vec<EntryOf<Types>> = entries.into_iter().collect();
        let rows = (batch.iter())
            .map(|e| Ok((e.index(), serde_json::to_vec(e)?)))
            .collect::<io::Result<Vec<_>>>()?;
        self.commit(move |tx| {
            let mut table = tx.open_table(ENTRIES).map_err(io::Error::other)?;
            for (index, bytes) in &rows {
                table
                    .insert(*index, bytes.as_slice())
                    .map_err(io::Error::other)?;
            }
            Ok(())
        })
        .await?;
        let mut log = self.0.lock();
        for entry in batch {
            log.entries.insert(entry.index(), entry);
        }
        flushed.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(&mut self, last: Option<LogIdOf<Types>>) -> io::Result<()> {
        let cut = last.map_or(0, |id| id.index + 1);
        self.commit(move |tx| {
            let mut table = tx.open_table(ENTRIES).map_err(io::Error::other)?;
            table.retain(|k, _| k < cut).map_err(io::Error::other)
        })
        .await?;
        self.0.lock().entries.split_off(&cut);
        Ok(())
    }

    async fn purge(&mut self, id: LogIdOf<Types>) -> io::Result<()> {
        let bytes = serde_json::to_vec(&id)?;
        self.commit(move |tx| {
            let mut meta = tx.open_table(META).map_err(io::Error::other)?;
            meta.insert("purged", bytes.as_slice())
                .map_err(io::Error::other)?;
            let mut table = tx.open_table(ENTRIES).map_err(io::Error::other)?;
            table.retain(|k, _| k > id.index).map_err(io::Error::other)
        })
        .await?;
        let mut log = self.0.lock();
        log.entries = log.entries.split_off(&(id.index + 1));
        log.purged = Some(id);
        Ok(())
    }
}

impl Log {
    /// Commits `write` to `state.redb` on a blocking thread, the log's lock not held: under a
    /// loaded disk a commit's fsync takes seconds, and on a worker of the runtime it held the
    /// requests the node answers there (`a_commit_stalled_on_its_disk_holds_no_worker`). The
    /// library makes one change of the log at a time, so they commit in its order.
    async fn commit(
        &self,
        write: impl FnOnce(&redb::WriteTransaction) -> io::Result<()> + Send + 'static,
    ) -> io::Result<()> {
        let (db, hold, committing) = {
            let log = self.0.lock();
            (log.db.clone(), log.hold.clone(), log.committing.clone())
        };
        let _waiting = committing.start();
        commit(db, hold, write).await
    }
}

/// Commits `write` to `db` on a blocking thread (`blocking`: the simulation's build, on this
/// one): a commit fsyncs, which under a loaded disk takes seconds. `hold`: what a test holds a commit with, as a slow disk would.
async fn commit(
    db: Arc<redb::Database>,
    hold: Option<Arc<std::sync::Mutex<()>>>,
    write: impl FnOnce(&redb::WriteTransaction) -> io::Result<()> + Send + 'static,
) -> io::Result<()> {
    icecore_node::node::blocking(move || commit_now(&db, hold.as_ref(), write))
        .await
        .map_err(io::Error::other)?
}

/// `commit` on the calling thread, which it blocks until the commit is on disk.
fn commit_now(
    db: &redb::Database,
    hold: Option<&Arc<std::sync::Mutex<()>>>,
    write: impl FnOnce(&redb::WriteTransaction) -> io::Result<()>,
) -> io::Result<()> {
    let _held = hold.map(|h| h.lock());
    let tx = db.begin_write().map_err(io::Error::other)?;
    write(&tx)?;
    tx.commit().map_err(io::Error::other)
}

/// What a node has applied: the state, up to where, and the last snapshot taken of it.
#[derive(Clone, Default)]
struct Applied<T> {
    state: Arc<StateOf<T>>,
    last: Option<LogIdOf<Types>>,
    membership: StoredMembershipOf<Types>,
    snapshot: Option<(SnapshotMetaOf<Types>, Vec<u8>)>,
}

/// The state machine: `State`, in memory, rebuilt at start from the snapshot in `state.redb`
/// and the log after it.
#[derive(Clone)]
struct Machine<T> {
    db: Arc<redb::Database>,
    applied: Arc<Mutex<Applied<T>>>,
    /// Tests: what `Config::hold_commit` holds, a snapshot's commit too.
    hold: Option<Arc<std::sync::Mutex<()>>>,
    /// Orders the snapshots kept, a built one and an installed one (`keep`).
    keeping: Arc<tokio::sync::Mutex<()>>,
    /// The node's copy of the state, which the node forgets as it stops (`apply`).
    plane: Option<Arc<PlaneOf<T>>>,
}

impl<T: Tenancy> Machine<T> {
    fn open(db: Arc<redb::Database>) -> anyhow::Result<Machine<T>> {
        let mut applied = Applied::default();
        let tx = db.begin_read()?;
        let meta_tbl = tx.open_table(META)?;
        match (
            meta_tbl.get("snapshot_meta")?,
            meta_tbl.get("snapshot_state")?,
        ) {
            (None, None) => {}
            (Some(m), Some(s)) => {
                let meta: SnapshotMetaOf<Types> = serde_json::from_slice(m.value())?;
                let state = s.value().to_vec();
                applied.state = Arc::new(
                    StateOf::load(&state)
                        .map_err(anyhow::Error::msg)
                        .context("the snapshot's state")?,
                );
                (applied.last, applied.membership) =
                    (meta.last_log_id, meta.last_membership.clone());
                applied.snapshot = Some((meta, state));
            }
            _ => bail!("incomplete snapshot in control-plane store"),
        }
        drop(meta_tbl);
        drop(tx);
        Ok(Machine {
            db,
            applied: Arc::new(Mutex::new(applied)),
            hold: None,
            keeping: Default::default(),
            plane: None,
        })
    }

    /// The plane stops at what this build cannot serve (`why`), and so does this node's part
    /// in the log: a stopped plane is a crashed node to its peers (crates/models/src/brands.rs,
    /// `stop`; crates/models/src/editions.rs, `halt` and `refuse`).
    fn stop(&self, why: String) -> io::Error {
        // (and the node serves no tenant from the copy it last confirmed: it waits as one
        // that has confirmed none, `class_unknown`, and keeps no class)
        self.plane.iter().for_each(|p| p.stop());
        io::Error::other(format!("{why}: the control plane stops"))
    }

    /// The snapshot is `state` as of `meta`: committed to `state.redb` first, then the one
    /// this node gives out. Committed on a blocking thread with no lock that a reader of the
    /// state takes (`a_snapshot_stalled_on_its_disk_holds_no_worker_and_no_reader`), one at a
    /// time, and never over a newer one kept meanwhile (a built snapshot and an installed one).
    async fn keep(&self, meta: SnapshotMetaOf<Types>, state: Vec<u8>) -> io::Result<()> {
        // (held by the commit itself until the snapshot is on disk and the one given out, so
        // the next checks what is kept only then, `a_snapshot_older_than_one_being_kept_is_
        // never_kept_over_it`; one let go by a snapshot dropped at shutdown runs on, and
        // `Consensus::shutdown` waits for it before the directory is free)
        let one = self.keeping.clone().lock_owned().await;
        let kept = self
            .applied
            .lock()
            .snapshot
            .as_ref()
            .map(|x| x.0.last_log_id);
        if kept.is_some_and(|kept| kept >= meta.last_log_id) {
            return Ok(());
        }
        let meta_bytes = serde_json::to_vec(&meta)?;
        let (db, hold, applied) = (self.db.clone(), self.hold.clone(), self.applied.clone());
        let keep = move || {
            commit_now(&db, hold.as_ref(), |tx| {
                let mut tbl = tx.open_table(META).map_err(io::Error::other)?;
                tbl.insert("snapshot_meta", meta_bytes.as_slice())
                    .map_err(io::Error::other)?;
                tbl.insert("snapshot_state", state.as_slice())
                    .map_err(io::Error::other)?;
                Ok(())
            })?;
            applied.lock().snapshot = Some((meta, state));
            drop(one);
            Ok(())
        };
        icecore_node::node::blocking(keep)
            .await
            .map_err(io::Error::other)?
    }
}

impl<T: Tenancy> RaftSnapshotBuilder<Types> for Machine<T> {
    type SnapshotData = Vec<u8>;

    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<Types, Vec<u8>>> {
        let (meta, snapshot) = {
            let applied = self.applied.lock();
            let (last_log_id, last_membership) = (applied.last, applied.membership.clone());
            let meta = SnapshotMeta {
                last_log_id,
                last_membership,
            };
            (meta, applied.state.encode())
        };
        self.keep(meta.clone(), snapshot.clone()).await?;
        Ok(Snapshot { meta, snapshot })
    }
}

impl<T: Tenancy> RaftStateMachine<Types> for Machine<T> {
    type SnapshotData = Vec<u8>;
    type SnapshotBuilder = Machine<T>;

    async fn applied_state(
        &mut self,
    ) -> io::Result<(Option<LogIdOf<Types>>, StoredMembershipOf<Types>)> {
        let applied = self.applied.lock();
        Ok((applied.last, applied.membership.clone()))
    }

    /// Every committed entry, in order. A command the state refuses is answered with the
    /// reason and changes nothing, on every node alike.
    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<Types>>> + Unpin + OptionalSend,
    {
        while let Some(next) = entries.next().await {
            let (entry, responder) = next?;
            // (a command this edition does not serve, a tenant's on a Core node, is not counted
            // applied and no answer is sent: the plane stops below. Its state stays the log's
            // prefix, as `NoTenants::apply` changes nothing; crates/models/src/editions.rs, `halt`)
            let halt = match &entry.payload {
                EntryPayload::Normal(c) if !StateOf::<T>::serves(c) => {
                    Some(format!("{c}: {}", crate::control::NEEDS_ENTERPRISE))
                }
                _ => None,
            };
            let mut applied = self.applied.lock();
            if halt.is_none() {
                applied.last = Some(entry.log_id);
            }
            let answer = match entry.payload {
                EntryPayload::Blank => Ok(()),
                // (`make_mut` copies the state only while a `Plane` still holds the last one)
                EntryPayload::Normal(c) => Arc::make_mut(&mut applied.state)
                    .apply(&c)
                    .map_err(String::from),
                EntryPayload::Membership(m) => {
                    applied.membership = StoredMembership::new(applied.last, m);
                    Ok(())
                }
            };
            // (a node without `agents`, the design notes §4.3: it applies every entry as every build
            // does, so no plane differs by build, and stops at a class it cannot serve; a
            // stopped plane is a crashed node to its peers: crates/models/src/brands.rs, the
            // rules `same` and `stop`)
            if let Some(why) = halt.or_else(|| applied.state.unserved()) {
                return Err(self.stop(why));
            }
            responder.into_iter().for_each(|r| r.send(answer.clone()));
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Machine<T> {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<Types>,
        snapshot: Vec<u8>,
    ) -> io::Result<()> {
        let state = StateOf::<T>::read(&snapshot)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        // (one it cannot serve is not read without what it holds: crates/models/src/
        // editions.rs, `refuse`)
        if let Some(why) = state.unserved() {
            return Err(self.stop(why));
        }
        self.keep(meta.clone(), snapshot).await?;
        let mut applied = self.applied.lock();
        (applied.state, applied.last) = (Arc::new(state), meta.last_log_id);
        applied.membership = meta.last_membership.clone();
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<SnapshotOf<Types, Vec<u8>>>> {
        let kept = self.applied.lock().snapshot.clone();
        Ok(kept.map(|(meta, snapshot)| Snapshot { meta, snapshot }))
    }
}

/// What one node asks another. The answer is the type its sender expects, encoded the same way.
#[derive(Serialize, Deserialize)]
enum Msg {
    Append(AppendEntriesRequest<Types>),
    Vote(VoteRequest<Types>),
    /// A leader hands its leadership to you: `TransferLeaderResponse`.
    Transfer(TransferLeaderRequest<Types>),
    /// The state's bytes follow the message (`split`), at most `control::MAX_STATE_BYTES`.
    // Limitation: a snapshot is one message, so a state is bounded by a frame. Send it in
    // parts when a cluster outgrows `MAX_STATE_BYTES`.
    Snapshot(VoteOf<Types>, SnapshotMetaOf<Types>),
    /// Commit this, if you are the leader: `Option<Result<(), String>>`, None if not.
    Propose(Command),
    /// How far is the log committed, if you are still the leader: `Option<u64>`, None if not.
    ReadIndex,
    /// Your vote and your log's last index: `(VoteOf<Types>, Option<u64>)`. An entry past
    /// the first (index 0, the voters'), or a committed vote: you heard from a leader.
    Probe,
    /// Make this node, which found its directory empty, a learner, and a voter once it holds
    /// your log, if you are the leader: `Option<bool>`, Some(true) once it is a voter.
    Rejoin(u64),
    /// This node, whose log goes this far, takes your entries if you lead: `Option<VoteOf>`,
    /// your vote once your replication to it starts from what it holds. (One that went
    /// further when its directory went would see its log go back, where the library stops: it
    /// hands its leadership to another voter instead, whose replication starts afresh.)
    Clear(u64, Option<u64>),
}

fn encode(msg: &impl Serialize) -> Bytes {
    let mut out = vec![WIRE];
    serde_json::to_writer(&mut out, msg).expect("a message is JSON");
    out.into()
}

/// A message and the bytes after it (a snapshot's state).
fn split<M: DeserializeOwned>(bytes: &[u8]) -> anyhow::Result<(M, &[u8])> {
    let Some((&WIRE, body)) = bytes.split_first() else {
        bail!("not a control-plane message of version {WIRE}");
    };
    let mut values = serde_json::Deserializer::from_slice(body).into_iter();
    let msg = values.next().context("an empty message")??;
    Ok((msg, &body[values.byte_offset()..]))
}

fn decode<M: DeserializeOwned>(bytes: &[u8]) -> anyhow::Result<M> {
    let (msg, rest) = split(bytes)?;
    anyhow::ensure!(rest.is_empty(), "bytes after a control-plane message");
    Ok(msg)
}

/// The library's calls to one peer.
struct Peer {
    to: u64,
    wire: Arc<dyn Wire>,
}

impl Peer {
    /// Sent within the library's deadline, not the peers' own timeout: a vote is answered once
    /// its voter has committed it, which a loaded disk makes slower than the peers' timeout.
    /// The wire's (the library's soft one) ends a call that heard nothing before the library's
    /// hard one does, so that the wire drops a stalled link (`peer_raw_within`).
    async fn call<A: DeserializeOwned>(
        &self,
        msg: Bytes,
        option: RPCOption,
    ) -> Result<A, Unreachable<Types>> {
        let within = Some(option.soft_ttl());
        let sent = tokio::time::timeout(option.hard_ttl(), self.wire.send(self.to, msg, within));
        let answer = sent.await.map_err(anyhow::Error::from).flatten();
        answer
            .and_then(|a| decode(&a))
            .map_err(Unreachable::from_string)
    }
}

struct Network(Arc<dyn Wire>);

impl RaftNetworkFactory<Types> for Network {
    type Network = Peer;

    async fn new_client(&mut self, to: u64, _: &()) -> Peer {
        Peer {
            to,
            wire: self.0.clone(),
        }
    }
}

impl RaftNetworkV2<Types> for Peer {
    type SnapshotData = Vec<u8>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<Types>,
        option: RPCOption,
    ) -> Result<AppendResult<Types>, RPCError<Types>> {
        let answer: StreamAppendResult<Types> =
            self.call(encode(&Msg::Append(rpc)), option).await?;
        Ok(answer.map_err(Into::into))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<Types>,
        option: RPCOption,
    ) -> Result<VoteResponse<Types>, RPCError<Types>> {
        Ok(self.call(encode(&Msg::Vote(rpc)), option).await?)
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<Types>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<Types>, RPCError<Types>> {
        Ok(self.call(encode(&Msg::Transfer(req)), option).await?)
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<Types>,
        snapshot: SnapshotOf<Types, Vec<u8>>,
        _cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<Types>, StreamingError<Types>> {
        let msg = encode(&Msg::Snapshot(vote, snapshot.meta));
        let msg = [&msg[..], &snapshot.snapshot].concat();
        Ok(self.call(msg.into(), option).await?)
    }
}

/// A node's part in the control plane's log, of the edition `T` (`control::Tenancy`).
pub struct ConsensusOf<T: Tenancy> {
    id: u64,
    voters: BTreeSet<u64>,
    raft: Raft<Types, Machine<T>>,
    gate: Mutex<Gate>,
    /// `settle`, while it runs.
    settling: Mutex<Option<tokio::task::JoinHandle<()>>>,
    applied: Arc<Mutex<Applied<T>>>,
    wire: Arc<dyn Wire>,
    plane: Arc<PlaneOf<T>>,
    /// The directory's lock (`hold`), let go at `shutdown`.
    held: Mutex<Option<std::fs::File>>,
    /// `state.redb`, open until its last holder is gone (a snapshot's task, or its commit on
    /// a blocking thread, may outlive the library's shutdown): waited for at `shutdown`.
    db: std::sync::Weak<redb::Database>,
    /// How its rejoin has gone (`diagnosis`): the `Msg::Clear` rounds it asked, those no
    /// leader cleared it in, and the `Msg::Rejoin`s that did not promote it.
    clears: AtomicU64,
    unclear: AtomicU64,
    rejoins_failed: AtomicU64,
    /// The rejoining nodes this node, leading, handed its leadership on for, not clearing them.
    handoffs: AtomicU64,
    /// Since when the library has waited for a commit of its log or vote (`LogInner`), for
    /// `diagnosis`: not the log itself, which holds `state.redb` open past `shutdown`.
    committing: Arc<Commits>,
}

/// What a node that found its directory empty takes from its peers until it is a voter
/// again (WipedVoter: it neither votes nor stands, `enable_elect` off, until Ungate). It has
/// forgotten its vote too: entries are taken only from a leader no older than the newest
/// vote half the cluster holds (itself not counted), which is at least every leader it helped elect, so
/// no leader deposed without knowing it counts its answers.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Gate {
    /// No vote, no entries: its peers have not said whether the cluster has a log.
    Shut,
    /// No vote; entries from the leader it was cleared by (`Msg::Clear`), if that leader is
    /// of at least the floor.
    Floor {
        floor: VoteOf<Types>,
        leader: Option<VoteOf<Types>>,
    },
    /// A first start: votes and entries of at least this vote, until its own vote is.
    Fresh(VoteOf<Types>),
    Open,
}

/// A peer's answer to `Msg::Probe`: its vote, its log's last index, and whether it is gated
/// before its own probe has settled or its rejoin (`Gate::Shut`, `Gate::Floor`).
type Probed = (VoteOf<Types>, Option<u64>, bool);

/// What a node gated at `open` makes of its peers' answers (`others` of them asked, of a
/// cluster of `voters`): its gate, or None to ask again. A first start if every other node
/// answered and none heard from a leader (no entry past its log's first, no committed vote:
/// a log is the durable word, a vote is committed only until its node stands for election,
/// `MC_wiped_known_by_vote`); a rejoin at the newest vote among them if one did and half the
/// cluster, itself not counted, answered (every majority it helped elect meets them), of the
/// nodes not gated themselves.
fn told(answers: &[Probed], others: usize, voters: usize) -> Option<Gate> {
    let heard =
        (answers.iter()).any(|(v, last, _)| v.is_committed() || last.is_some_and(|i| i > 0));
    // (a gated node's vote is one it does not remember: no floor, and it counts for no half)
    let kept: Vec<VoteOf<Types>> = (answers.iter()).filter(|a| !a.2).map(|a| a.0).collect();
    let floor = kept
        .iter()
        .copied()
        .reduce(|m, v| if v > m { v } else { m });
    match floor {
        Some(floor) if heard && kept.len() * 2 >= voters => Some(Gate::Floor {
            floor,
            leader: None,
        }),
        _ if !heard && answers.len() == others => Some(floor.map_or(Gate::Open, Gate::Fresh)),
        _ => None,
    }
}

/// Whether a node behind `gate` takes a vote asked for (`ask`) or a leader's entries, of
/// `vote`: rejoining, no vote, and entries only from the leader that cleared it; at a first
/// start, both at the floor and above.
fn admitted(gate: Gate, vote: &VoteOf<Types>, ask: bool) -> bool {
    match gate {
        Gate::Open => true,
        Gate::Floor {
            leader: Some(l), ..
        } => !ask && vote.leader_id() == l.leader_id(),
        Gate::Floor { leader: None, .. } | Gate::Shut => false,
        Gate::Fresh(floor) => vote.leader_id() >= floor.leader_id(),
    }
}

/// The leader a rejoining node takes entries from: the newest of the votes the nodes that
/// lead answered `Msg::Clear` with, if it is at the floor or above.
fn clearer(
    votes: impl IntoIterator<Item = VoteOf<Types>>,
    floor: VoteOf<Types>,
) -> Option<VoteOf<Types>> {
    (votes.into_iter())
        .filter(|v| v.leader_id() >= floor.leader_id())
        .reduce(|m, v| if v > m { v } else { m })
}

/// The voter a leader (`me`) hands its leadership to rather than clear node `id`: another,
/// and not `id`, which stands for no election while it rejoins. It may name a node that
/// cannot lead (down, or rejoining too, which refuses it): the election timer is then the
/// fallback.
fn handoff(voters: &BTreeSet<u64>, me: u64, id: u64) -> Option<u64> {
    voters.iter().copied().find(|&v| v != me && v != id)
}

/// One instance a directory: two raft instances on one log write it over each other (a node
/// dropped and opened again in one process while its old control plane is still stopping, or
/// two processes given one data directory). An open waits up to `PATIENCE` twice for the
/// holder to shut down (a restart: the old one stops within a quarter of a lease), then
/// refuses.
async fn hold(dir: &Path) -> anyhow::Result<std::fs::File> {
    std::fs::create_dir_all(dir)?;
    let path = dir.join("lock");
    let f = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)?;
    let until = crate::clock::tokio_now() + 2 * PATIENCE;
    loop {
        match f.try_lock() {
            Ok(()) => return Ok(f),
            Err(std::fs::TryLockError::WouldBlock) if crate::clock::tokio_now() < until => {
                tokio::time::sleep(Duration::from_millis(20)).await
            }
            // (or the lock itself failed: refused all the same)
            Err(e) => bail!("{}: another control plane holds it ({e})", path.display()),
        }
    }
}

/// What `write_local` says of an entry the library discarded, on whichever node: `propose`
/// asks again on it.
// Limitation: matched by its text, which crosses the wire as an error's; a typed answer is a
// change of the peers' message format (`WIRE`)
const DISCARDED: &str = "the entry was discarded on a change of leader";

/// What the leader answered; None if this node is not the leader, and did nothing.
fn led<A, E>(answer: Result<A, RaftError<Types, E>>) -> anyhow::Result<Option<A>>
where
    E: TryAsRef<openraft::errors::ForwardToLeader<Types>>
        + std::error::Error
        + Send
        + Sync
        + 'static,
{
    match answer {
        Ok(answer) => Ok(Some(answer)),
        Err(e) if e.forward_to_leader().is_some() => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// How long a runtime takes to end, after it drops the core's task (`core_panicked`).
const ENDED: Duration = Duration::from_secs(1);

/// Whether the library's core panicked, by its metrics: `RaftCore::main` says why it stopped
/// (`running_state`) before it ends, and a panic ends it with nothing said, or with
/// `Fatal::Panicked`. `Consensus::open` aborts the process then (`icecore_node::panics`); a stop
/// or a storage error is answered as before. Pending while the core runs. A runtime that ends
/// drops the core's task, which ends with nothing said too; its watcher, dropped with it within
/// `ENDED`, says nothing then.
async fn core_panicked(
    mut m: openraft::alias::WatchReceiverOf<Types, openraft::RaftMetrics<Types>>,
) -> bool {
    use openraft::async_runtime::watch::WatchReceiver;
    use openraft::errors::Fatal;
    loop {
        match &m.borrow_watched().running_state {
            Err(Fatal::Panicked) => return true,
            Err(_) => return false,
            Ok(()) => {}
        }
        if m.changed().await.is_err() && m.borrow_watched().running_state.is_ok() {
            // Limitation: a runtime ending in more than `ENDED` reads as a panic; a flag from the
            // panic hook if one is seen
            tokio::time::sleep(ENDED).await;
            return true;
        }
    }
}

/// The Enterprise edition's.
pub type Consensus = ConsensusOf<Edition>;

impl<T: Tenancy> ConsensusOf<T> {
    /// Opens (and recovers from `dir`) and starts. The cluster forms by itself once every one
    /// of `voters` has been up (`settle`): a node with no log names the voters as the log's
    /// first entry, the same entry on every node, and the first election settles whose log it
    /// is. A node with a log needs a majority up, as ever.
    pub async fn open(
        cfg: Config,
        wire: Arc<dyn Wire>,
        plane: Arc<PlaneOf<T>>,
    ) -> anyhow::Result<Arc<ConsensusOf<T>>> {
        let mut config = library_config(&cfg);
        let held = Mutex::new(Some(hold(&cfg.dir).await?));
        let db = open_db(&cfg.dir)?;
        let (log, mut machine) = (Log::open(db.clone())?, Machine::open(db.clone())?);
        let committing = log.0.lock().committing.clone();
        // An empty directory: a first start of the cluster, or this node's directory lost
        // (WipedVoter's Wipe). Noted before anything is taken into it, so that a node stopped
        // while it rejoins starts gated again.
        let (empty, stored) = {
            let l = log.0.lock();
            let last = (l.entries.keys().next_back().copied()).or(l.purged.map(|p| p.index));
            let empty = l.vote.is_none() && l.entries.is_empty() && l.purged.is_none();
            (empty && machine.applied.lock().snapshot.is_none(), last)
        };
        if empty {
            set_rejoining(&db, true)?;
        }
        let gated = rejoining(&db)?;
        config.enable_elect = !gated;
        let store = db;
        log.0.lock().hold = cfg.hold_commit.clone();
        machine.hold = cfg.hold_commit.clone();
        machine.plane = Some(plane.clone());
        let (applied, db) = (machine.applied.clone(), Arc::downgrade(&machine.db));
        let config = Arc::new(config.validate()?);
        let raft = Raft::new(cfg.id, config, Network(wire.clone()), log, machine).await?;
        // (a core that panicked leaves the node half alive: the process ends instead)
        let panicked = core_panicked(raft.metrics());
        tokio::spawn(icecore_node::panics::abort_if(
            panicked,
            "the control plane's core panicked",
        ));
        // The library's metrics read as an empty node's until its core has read the store,
        // and a probe is answered from them: a node opened again while a wiped one probed
        // told it the cluster had no log, and it took a first start (WipedVoter's `loaded`,
        // `MC_wiped_probe_unloaded`). Nothing is answered before they say what was read (its
        // last index; the vote is in the same report).
        let read = move |m: &openraft::RaftMetrics<Types>| m.last_log_index >= stored;
        raft.wait(Some(PATIENCE))
            .metrics(read, "the store read")
            .await?;
        let c = Arc::new(ConsensusOf {
            id: cfg.id,
            voters: cfg.voters.into_iter().collect(),
            raft,
            gate: Mutex::new(if gated { Gate::Shut } else { Gate::Open }),
            settling: Mutex::new(None),
            clears: AtomicU64::new(0),
            unclear: AtomicU64::new(0),
            rejoins_failed: AtomicU64::new(0),
            handoffs: AtomicU64::new(0),
            committing,
            applied,
            wire,
            plane,
            held,
            db,
        });
        // (a cluster of one has no one to ask)
        if gated && c.voters.len() == 1 {
            c.clone().settle(store).await;
        } else if gated {
            *c.settling.lock() = Some(tokio::spawn(c.clone().settle(store)));
        } else {
            drop(store);
        }
        Ok(c)
    }

    /// A node gated at `open`: a first start of the cluster if every other node says it never
    /// heard from a leader (it initializes the log, as they do), else its directory was lost
    /// and it rejoins (WipedVoter, `Tell::Every`; `MC_wiped_first_by_majority` is what a
    /// majority's word alone lets through). Once a leader answers that it promoted it, it
    /// votes and stands (Ungate).
    /// Limitation: a first start waits for every node to answer, and a rejoin for half the
    /// cluster; one node that never comes holds a first start back.
    async fn settle(self: Arc<Self>, db: Arc<redb::Database>) {
        let others: Vec<u64> = self
            .voters
            .iter()
            .copied()
            .filter(|&v| v != self.id)
            .collect();
        // (None: a first start; else the floor it rejoins at)
        let rejoin = loop {
            let probes = others
                .iter()
                .map(|&to| self.call::<Probed>(to, &Msg::Probe));
            let answers: Vec<Probed> = (futures::future::join_all(probes).await)
                .into_iter()
                .flatten()
                .collect();
            if let Some(gate) = told(&answers, others.len(), self.voters.len()) {
                *self.gate.lock() = gate;
                match gate {
                    Gate::Floor { floor, .. } => break Some(floor),
                    _ => break None,
                }
            }
            tokio::time::sleep(RETRY).await;
        };
        if let Some(floor) = rejoin {
            tracing::warn!(
                "the control plane's directory is empty and the cluster has a log: rejoining as a learner"
            );
            loop {
                // (asked of every node: it took no leader's entries yet, and may know of none)
                let last = {
                    use openraft::async_runtime::watch::WatchReceiver;
                    self.raft.metrics().borrow_watched().last_log_index
                };
                let clear = Msg::Clear(self.id, last);
                let asks = others
                    .iter()
                    .map(|&to| self.call::<Option<VoteOf<Types>>>(to, &clear));
                let answers = futures::future::join_all(asks).await;
                let leader = clearer(answers.into_iter().flatten().flatten(), floor);
                self.clears.fetch_add(1, Ordering::Relaxed);
                self.unclear
                    .fetch_add(leader.is_none() as u64, Ordering::Relaxed);
                if let Some(leader) = leader {
                    *self.gate.lock() = Gate::Floor {
                        floor,
                        leader: Some(leader),
                    };
                    let to = leader.leader_id().node_id;
                    let rejoin = self.call::<Option<bool>>(to, &Msg::Rejoin(self.id));
                    if rejoin.await == Some(Some(true)) {
                        break;
                    }
                    self.rejoins_failed.fetch_add(1, Ordering::Relaxed);
                }
                tokio::time::sleep(RETRY).await;
            }
        } else {
            // (refused if it initialized before a stop: then there is nothing to do)
            let _ = self.raft.initialize(self.voters.clone()).await;
            // A vote it forgot is not given again lower: it votes and takes entries at the
            // floor and above, and stands for no election, until its own vote is there. (The
            // node of the newest vote is there at once, and stands.)
            let gate = *self.gate.lock();
            if let Gate::Fresh(floor) = gate {
                let at =
                    move |m: &openraft::RaftMetrics<Types>| m.vote.leader_id() >= floor.leader_id();
                let _ = self
                    .raft
                    .wait(None)
                    .metrics(at, "its vote at the floor")
                    .await;
            }
        }
        // (if the mark cannot be cleared, gated still, and so again at the next start)
        let cleared = set_rejoining(&db, false);
        if cleared
            .inspect_err(|e| tracing::error!("the control plane: {e:#}"))
            .is_ok()
        {
            *self.gate.lock() = Gate::Open;
            self.raft.runtime_config().elect(true);
            if rejoin.is_some() {
                tracing::warn!("rejoined the control plane as a voter");
            }
        }
    }

    /// `to`'s answer to `msg`, if it gave one in time.
    fn call<A: DeserializeOwned>(
        &self,
        to: u64,
        msg: &Msg,
    ) -> impl Future<Output = Option<A>> + use<A, T> {
        let sent = self.wire.send(to, encode(msg), Some(PATIENCE));
        async move {
            let answer = tokio::time::timeout(PATIENCE, sent).await;
            let answer = answer.map_err(anyhow::Error::from).flatten();
            answer.and_then(|b| decode(&b)).ok()
        }
    }

    /// Refuses what a gated node does not take (`Gate`): a vote asked for (`ask`) or a
    /// leader's entries, of `vote`.
    fn admits(&self, vote: &VoteOf<Types>, ask: bool) -> anyhow::Result<()> {
        let gate = *self.gate.lock();
        anyhow::ensure!(admitted(gate, vote, ask), "rejoining ({gate:?}): not taken");
        Ok(())
    }

    /// `Msg::Clear` from node `id`, whose log goes as far as `last`: this leader's vote; None
    /// if it does not lead, or if its replication to the node went further (it hands its
    /// leadership on).
    async fn clear_local(&self, id: u64, last: Option<u64>) -> Option<VoteOf<Types>> {
        let (leads, vote, ahead) = {
            use openraft::async_runtime::watch::WatchReceiver;
            let metrics = self.raft.metrics();
            let m = metrics.borrow_watched();
            let matched = m
                .replication
                .as_ref()
                .and_then(|r| r.get(&id).cloned().flatten());
            let ahead = matched.map(|l| l.index()) > last;
            (m.current_leader == Some(self.id), m.vote, ahead)
        };
        if !leads {
            return None;
        }
        if !ahead {
            // (its replication had backed off while the node refused appends, gated: it goes
            // at once now that the node takes them, not after the backoff)
            let _ = self.raft.trigger().reset_backoff([id]).await;
            return Some(vote);
        }
        // (to another voter: a leader re-elected keeps none of its replication, but one that
        // leads already starts no election of its own)
        if let Some(to) = handoff(&self.voters, self.id, id) {
            self.handoffs.fetch_add(1, Ordering::Relaxed);
            let _ = self.raft.trigger().transfer_leader(to).await;
            return None;
        }
        // Limitation: none to hand it to (a cluster of two, where the node votes for no one): the
        // replication to it starts from nothing, once, which the history test saw race a purge
        // in clusters of more. Move to a hand-off the receiver takes if two-node clusters
        // matter.
        let reset = self.raft.trigger().allow_next_revert(&id, true).await;
        reset.ok().and_then(|r| r.ok()).map(|_| vote)
    }

    /// WipedVoter's Demote, Check and Promote for node `id`, by the leader; None if this node
    /// is not the leader. Each step is the library's membership change, and asked again the
    /// whole is done again, by whoever leads then: a node whose answer was lost is made a
    /// learner again, and a promotion is made on what this leader saw (`MC_wiped_promoted_early`
    /// is a promotion before the learner holds the log).
    async fn rejoin_local(&self, id: u64) -> anyhow::Result<Option<bool>> {
        anyhow::ensure!(
            id != self.id && self.voters.contains(&id),
            "{id} is no other node of this cluster"
        );
        let (voter, at) = {
            use openraft::async_runtime::watch::WatchReceiver;
            use openraft::vote::RaftLeaderId;
            let metrics = self.raft.metrics();
            let m = metrics.borrow_watched();
            let voter = (m.membership_config.membership().voter_ids()).any(|v| v == id);
            (
                voter,
                m.vote
                    .is_committed()
                    .then(|| m.vote.leader_id().to_committed()),
            )
        };
        // (a node that does not lead is told so by the library's first change, and does none)
        let Some(at) = at else { return Ok(None) };
        self.rejoin_at(id, voter, at).await
    }

    /// `rejoin_local`'s steps, as of what it read under leader `at`: each membership change
    /// only while `at` is still the leader. A handler's future is dropped at `PATIENCE`, and
    /// the change it asked for goes on in the library: one that outlived its leadership would
    /// make a node promoted since a learner again, for good.
    async fn rejoin_at(
        &self,
        id: u64,
        voter: bool,
        at: openraft::type_config::alias::CommittedLeaderIdOf<Types>,
    ) -> anyhow::Result<Option<bool>> {
        let still = || {
            [openraft::Precondition::CommittedLeaderId {
                committed_leader_id: at,
            }]
        };
        let one = BTreeSet::from([id]);
        // Demote: what it answers counts for nothing while it has not the log. (Kept a
        // learner: a leader after this one sends it the log, so it learns whom to ask.)
        if voter {
            let demote = ChangeMembers::RemoveVoters(one.clone());
            let removed = self.raft.change_membership_if(demote, true, still());
            if led(removed.await)?.is_none() {
                return Ok(None);
            }
        }
        let Some(added) = led(self.raft.add_learner(id, (), false).await)? else {
            return Ok(None);
        };
        // Check: it holds this leader's log, as far as the entry that made it a learner
        let held = self.raft.wait(Some(PATIENCE));
        held.replication(id, Some(added.log_id.index()), u64::MAX)
            .await?;
        // Promote
        let promote = ChangeMembers::AddVoterIds(one);
        let promoted = self.raft.change_membership_if(promote, false, still());
        Ok(led(promoted.await)?.map(|_| true))
    }

    /// Peer `from`'s message (whatever `Wire::send` carried; `from` as its connection was
    /// authenticated), and the answer to send back.
    pub async fn receive(&self, from: u64, msg: Bytes) -> anyhow::Result<Bytes> {
        let answer = async {
            let (msg, state) = split(&msg)?;
            let snapshot = matches!(msg, Msg::Snapshot(..));
            anyhow::ensure!(snapshot || state.is_empty(), "bytes after a message");
            Ok(match msg {
                Msg::Append(rpc) => {
                    self.admits(&rpc.vote, false)?;
                    encode(
                        &self
                            .raft
                            .append_entries(rpc)
                            .await?
                            .map_err(StreamAppendError::from),
                    )
                }
                Msg::Vote(rpc) => {
                    self.admits(&rpc.vote, true)?;
                    encode(&self.raft.vote(rpc).await?)
                }
                // (a node that stands for no election, rejoining, takes no leadership either:
                // the library's transfer stands whatever `enable_elect` says; and only from
                // the leader that hands it on, which any peer could otherwise depose)
                Msg::Transfer(req) => {
                    let leader = req.from_leader().leader_id().node_id;
                    anyhow::ensure!(leader == from, "{from} hands on {leader}'s leadership");
                    self.admits(req.from_leader(), true)?;
                    encode(&self.raft.handle_transfer_leader(req).await?)
                }
                Msg::Snapshot(vote, meta) => {
                    self.admits(&vote, false)?;
                    // (refused here, for its sender: the library would stop for good on a
                    // snapshot its state machine cannot install; one of a state this build
                    // does not serve is installed, and stops the plane: `install_snapshot`)
                    StateOf::<T>::read(state)
                        .map_err(anyhow::Error::msg)
                        .context("a snapshot that is no state")?;
                    let snapshot = state.to_vec();
                    encode(
                        &self
                            .raft
                            .install_full_snapshot(vote, Snapshot { meta, snapshot })
                            .await?,
                    )
                }
                Msg::Propose(c) => encode(&self.write_local(c).await?),
                // A leader answers only after a majority has answered it since the question: one
                // that was deposed without knowing cannot (the KeyLease model, Answer).
                Msg::ReadIndex => encode(&self.read_index_local().await?),
                Msg::Probe => {
                    use openraft::async_runtime::watch::WatchReceiver;
                    let m = self.raft.metrics();
                    let m = m.borrow_watched();
                    let gated = matches!(*self.gate.lock(), Gate::Shut | Gate::Floor { .. });
                    encode(&(m.vote, m.last_log_index, gated))
                }
                // (a node asks for itself alone: a demotion of another, late or replayed, could
                // leave a healthy voter a learner)
                Msg::Rejoin(id) | Msg::Clear(id, _) if id != from => {
                    bail!("{from} asks for {id}")
                }
                Msg::Rejoin(id) => encode(&self.rejoin_local(id).await?),
                Msg::Clear(id, last) => encode(&self.clear_local(id, last).await),
            })
        };
        tokio::time::timeout(PATIENCE, answer).await?
    }

    /// The Ask of crates/models/src/control.rs's `Propose`, on the leader: the answer, or None
    /// if this node is not the leader and appended nothing (`ask` asks again). An entry the
    /// library discarded (another leader's log took its place here) is said as such a None,
    /// but it may be committed yet, through a node that holds it: it is an error here,
    /// `DISCARDED`, which `propose` asks again on, on the node that asked.
    async fn write_local(&self, c: Command) -> anyhow::Result<Option<Result<(), String>>> {
        let written = self.raft.client_write(c).await;
        if let Err(RaftError::APIError(ClientWriteError::LogEntryDiscarded(f))) = &written {
            bail!("{DISCARDED} ({f})");
        }
        Ok(led(written)?.map(|done| done.data))
    }

    async fn read_index_local(&self) -> anyhow::Result<Option<u64>> {
        let read = self.raft.ensure_linearizable(ReadPolicy::ReadIndex).await;
        Ok(led(read)?.map(|id| id.index()))
    }

    /// The leader's answer to `msg`, this node's own if it is the leader. A node that says it
    /// is not the leader did nothing, and the question is asked again of whoever is by then.
    async fn ask<A, F, Fut>(&self, msg: &Msg, mut local: F) -> anyhow::Result<A>
    where
        A: DeserializeOwned,
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<Option<A>>>,
    {
        let mut encoded = None;
        let answered = async {
            loop {
                let answer = match self.leader() {
                    Some(id) if id == self.id => local().await?,
                    Some(id) => {
                        let bytes = encoded.get_or_insert_with(|| encode(msg)).clone();
                        decode::<Option<A>>(&self.wire.send(id, bytes, Some(PATIENCE)).await?)?
                    }
                    None => None,
                };
                if let Some(answer) = answer {
                    return Ok(answer);
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(PATIENCE, answered).await?
    }

    /// Commits `c`, from any node. Ok(Ok(())) once it is committed and applied on the leader;
    /// Ok(Err(why)) if the state refused it, which is committed too and changes nothing; Err
    /// if no leader took it in time: it may be committed yet, now or later.
    ///
    /// An entry the library discarded (`DISCARDED`) is asked again once, here, while the
    /// caller waits: done is done, and a refusal, which may be of the first time's doing, is an
    /// Err, as a second discard is (`Propose`'s `AskAgain`; `MC_propose_reask` trusted the
    /// refusal, `MC_propose_unknown` asked no more). Not on the leader that discarded it: its
    /// ask would go on after this one gave up.
    pub async fn propose(&self, c: Command) -> anyhow::Result<Result<(), String>> {
        let msg = Msg::Propose(c.clone());
        let first = self.ask(&msg, || self.write_local(c.clone())).await;
        match first {
            Err(e) if format!("{e:#}").contains(DISCARDED) => {
                match self.ask(&msg, || self.write_local(c.clone())).await? {
                    Ok(()) => Ok(Ok(())),
                    Err(why) => bail!(
                        "{DISCARDED}, and may be committed yet: asked again, it is refused \
                         ({why}), which may be of its first time"
                    ),
                }
            }
            answer => answer,
        }
    }

    /// the KeyLease model's Ask, Answer and Apply for this node: note the time, ask the leader how
    /// far the log is committed, wait until this node has applied that far, and only then tell
    /// the plane its copy was good as of the question. Err: no leader answered, and the plane
    /// is left as it was (its lease then runs out by itself).
    pub async fn confirm(&self) -> anyhow::Result<()> {
        let asked = crate::clock::tokio_now();
        let index: u64 = self
            .ask(&Msg::ReadIndex, || self.read_index_local())
            .await?;
        self.raft
            .wait(Some(PATIENCE))
            .applied_index_at_least(Some(index), "confirm")
            .await?;
        let state = self.applied.lock().state.clone();
        self.plane.confirmed(asked, state);
        Ok(())
    }

    /// Whether this node found its directory empty and is no voter yet (`Gate`, WipedVoter):
    /// it neither votes nor stands until a leader promotes it.
    pub fn rejoining(&self) -> bool {
        *self.gate.lock() != Gate::Open
    }

    /// The state as this node has applied it.
    pub fn state(&self) -> Arc<StateOf<T>> {
        self.applied.lock().state.clone()
    }

    /// The leader this node knows of. None also once this node's part has stopped: the library
    /// stops for good on an error of its log or its vote (an `fdatasync` that failed), and the
    /// leader it knew then is no news.
    pub fn leader(&self) -> Option<u64> {
        use openraft::async_runtime::watch::WatchReceiver;
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        (metrics
            .running_state
            .is_ok()
            .then_some(metrics.current_leader))
        .flatten()
    }

    /// Whether this node's part stopped for good (`leader`): its log or vote failed on disk
    /// (`state.redb`: redb latches the failure, and the library retries nothing), or the node
    /// shuts down. The node goes on serving its streams; `/health` and
    /// `icecore_control_stopped` say it.
    pub fn stopped(&self) -> bool {
        use openraft::async_runtime::watch::WatchReceiver;
        self.raft.metrics().borrow_watched().running_state.is_err()
    }

    /// Stops this node's part, as a failed write of its log or vote does (tests).
    #[cfg(all(test, feature = "enterprise"))]
    pub(crate) async fn stop(&self) {
        self.raft.shutdown().await.unwrap();
    }

    /// The term this node leads the log in, if it does (`leader` is this node, from the same
    /// reading of the library's metrics).
    pub fn led_term(&self) -> Option<u64> {
        use openraft::async_runtime::watch::WatchReceiver;
        let metrics = self.raft.metrics();
        let m = metrics.borrow_watched();
        let leads = m.running_state.is_ok() && m.current_leader == Some(self.id);
        leads.then_some(m.current_term)
    }

    /// How long the library has waited for the oldest commit of its log or vote under way
    /// (`Commits`), None if none is: it waits for it before anything else, an election's timer
    /// too (`icecore_control_commit_wait_seconds`).
    pub fn commit_wait(&self) -> Option<Duration> {
        self.committing.since().map(crate::clock::elapsed)
    }

    /// What this node's part is doing, for a test that failed or an operator's question: the
    /// library's term, vote, log and leader as it reads them, the membership, how far the
    /// leader's replication to each peer went, the gate, and how its rejoin went.
    pub fn diagnosis(&self) -> String {
        use openraft::async_runtime::watch::WatchReceiver;
        let metrics = self.raft.metrics();
        let m = metrics.borrow_watched();
        let matched: Vec<String> = (m.replication.iter().flatten())
            .map(|(id, l)| format!("{id}:{:?}", l.as_ref().map(|l| l.index())))
            .collect();
        let membership = m.membership_config.membership();
        let voters: Vec<u64> = membership.voter_ids().collect();
        let learners: Vec<u64> = membership.non_write_voter_ids().collect();
        let n = |a: &AtomicU64| a.load(Ordering::Relaxed);
        format!(
            "node {} {:?} term {} vote {} last {:?} committed {:?} leader {:?} voters {voters:?} \
             learners {learners:?} matched [{}] gate {:?} clears {} unclear {} rejoins_failed {} \
             handoffs {} committing {:?}",
            self.id,
            m.state,
            m.current_term,
            m.vote,
            m.last_log_index,
            m.cluster_committed.map(|l| l.index()),
            m.current_leader,
            matched.join(" "),
            *self.gate.lock(),
            n(&self.clears),
            n(&self.unclear),
            n(&self.rejoins_failed),
            n(&self.handoffs),
            self.commit_wait(),
        )
    }

    /// A node that drains (SIGTERM, `Node::drain`): its peers no longer reach it, so from here
    /// it neither leads nor stands for an election. Leading, it hands its leadership to
    /// another voter first (`handoff`'s choice, as `clear_local`'s) and waits a quarter of a
    /// lease at most to be told another leads (an answer to its own heartbeat says so); then
    /// its part stops, as a killed node's does, and a node it named that cannot lead leaves
    /// the election to the timer.
    pub async fn leave(&self) {
        if self.led_term().is_some()
            && let Some(to) = handoff(&self.voters, self.id, self.id)
        {
            self.handoffs.fetch_add(1, Ordering::Relaxed);
            let _ = self.raft.trigger().transfer_leader(to).await;
            let quarter = Duration::from_millis(crate::control::CONFIRM_MS);
            let until = crate::clock::tokio_now() + quarter;
            while self.led_term().is_some() && crate::clock::tokio_now() < until {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        self.shutdown().await;
    }

    /// Stops the node's part: its tasks end and its files are closed before this returns.
    pub async fn shutdown(&self) {
        let settling = self.settling.lock().take();
        if let Some(settling) = settling {
            settling.abort();
            let _ = settling.await; // (its handle on the directory's store let go)
        }
        let _ = self.raft.shutdown().await;
        // (a snapshot's commit under way holds `state.redb` open: the next open of the
        // directory would find it so, `a_second_control_plane_on_a_directory_waits_…`)
        let until = crate::clock::tokio_now() + PATIENCE;
        while self.db.strong_count() > 0 && crate::clock::tokio_now() < until {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.held.lock().take(); // (the directory is free for the next open)
    }
}

/// The files: what is read back is what was written and synced, whatever happened to the end
/// of the file, and damage is never read as data.
/// The commands the log's tests commit, by edition: the Enterprise edition creates a tenant, a
/// Core cluster is given a list of one node. Either is applied once and refused the second time,
/// and `seen` says whether a state holds it. (`acme` is the first, `bolt` the second.)
#[cfg(test)]
mod probe {
    use super::*;


    pub fn command(name: &str) -> Command {
        let from = ["acme", "bolt"].iter().position(|n| *n == name).unwrap() as u64;
        list_of(from, name)
    }


    fn list_of(from: u64, name: &str) -> Command {
        Command::Replace {
            from,
            nodes: vec![crate::proto::Member {
                id: 1,
                domain: "d".into(),
                addr: format!("tcp://{name}:7000"),
            }],
            rules: crate::proto::Rules {
                scheme: 1,
                target_copies: 3,
                copies: Default::default(),
            },
        }
    }


    pub fn seen(state: &crate::control::State, name: &str) -> bool {
        let at = ["acme", "bolt"].iter().position(|n| *n == name).unwrap() as u64;
        let addr = format!("tcp://{name}:7000");
        state
            .list()
            .is_some_and(|l| l.version > at && l.nodes[0].addr == addr)
    }


}

#[cfg(test)]
mod props {
    use super::*;
    type Machine = super::Machine<Edition>;

    /// Why: the library's core is a task of tokio's, so a panic in it fails no thread the
    /// panic hook could name, and left a node that answered reads with no control plane
    /// (the design notes, 2.5). The core says why it stopped before it ends
    /// (`running_state`); one that ended with nothing said, or said it panicked, panicked. A
    /// stop or a storage error is not a panic.
    #[tokio::test(start_paused = true)]
    async fn a_core_that_ends_without_saying_why_panicked_and_one_that_stopped_did_not() {
        use openraft::errors::Fatal;
        use openraft::type_config::TypeConfigExt;
        use openraft::{RaftMetrics, WatchSender};
        let said = |why: Option<Fatal<Types>>| {
            let (tx, rx) = Types::watch_channel(RaftMetrics::<Types>::new_initial(1));
            if let Some(why) = why {
                let mut m = RaftMetrics::<Types>::new_initial(1);
                m.running_state = Err(why);
                tx.send(m).unwrap();
            }
            drop(tx);
            core_panicked(rx)
        };
        assert!(said(None).await, "ended with nothing said");
        assert!(said(Some(Fatal::Panicked)).await);
        assert!(!said(Some(Fatal::Stopped)).await);
        // (a core that goes on: no answer)
        let (_tx, rx) = Types::watch_channel(RaftMetrics::<Types>::new_initial(1));
        let running = tokio::time::timeout(Duration::from_millis(50), core_panicked(rx));
        assert!(running.await.is_err());
    }

    /// Why: a runtime that ends with the core running (a node's exit, a test's end) drops the
    /// core's task, which ends with nothing said, as a panic's does; its watcher woke before it
    /// was dropped too and aborted the process (CI's `props_control` test ended in SIGABRT, no
    /// panic reported). A core ended with its runtime is no panic.
    #[test]
    fn a_core_ended_with_its_runtime_is_no_panic() {
        use openraft::RaftMetrics;
        use openraft::type_config::TypeConfigExt;
        use std::sync::atomic::{AtomicBool, Ordering};
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let said = Arc::new(AtomicBool::new(false));
        let (tx, rx) = Types::watch_channel(RaftMetrics::<Types>::new_initial(1));
        let watcher = said.clone();
        rt.spawn(async move { watcher.store(core_panicked(rx).await, Ordering::SeqCst) });
        rt.block_on(async {
            tokio::task::yield_now().await;
            drop(tx); // (the core's task, dropped first)
            tokio::time::sleep(Duration::from_millis(50)).await;
        });
        drop(rt);
        assert!(
            !said.load(Ordering::SeqCst),
            "a core ended with its runtime panicked"
        );
    }

    /// Why: the header is how a file of another format, or no control-plane file at all, is
    /// refused before a record of it is read. It must name this format, and bytes that do
    /// not begin with it are no file of ours.
    #[test]
    fn the_library_is_given_this_node_s_timeouts_and_snapshot_rule() {
        // Why: a field left to the library's default is a cluster that elects on other
        // timeouts than its operator set, keeps a log it should have purged, or gives a
        // snapshot of megabytes 200 ms. None of the library's defaults is one of these.
        let cfg = Config {
            heartbeat_ms: 71,
            election_ms: (313, 617),
            ..Default::default()
        };
        let c = library_config(&cfg);
        assert_eq!(c.heartbeat_interval, 71);
        assert_eq!((c.election_timeout_min, c.election_timeout_max), (313, 617));
        assert_eq!(
            c.snapshot_policy,
            SnapshotPolicy::LogsSinceLast(SNAPSHOT_EVERY)
        );
        assert_eq!(c.max_in_snapshot_log_to_keep, SNAPSHOT_EVERY);
        assert_eq!(c.purge_batch_size, SNAPSHOT_EVERY);
        assert_eq!(c.install_snapshot_timeout, SNAPSHOT_MS);
        let d = openraft::Config::default();
        assert_ne!(d.max_in_snapshot_log_to_keep, SNAPSHOT_EVERY);
        assert_ne!(d.purge_batch_size, SNAPSHOT_EVERY);
        assert_ne!(d.install_snapshot_timeout, SNAPSHOT_MS);
        assert!(c.validate().is_ok());
    }

    /// Why: the floor is the newest vote of half the cluster, so that every leader the
    /// wiped node helped elect is at or under it. A node that is itself gated (its directory
    /// lost too, its probe not settled) answers with a vote it does not remember: of five,
    /// two wiped and the term-5 leader out of reach, its answer with those of a deposed term-4
    /// leader and its follower made a floor under term 5, and the deposed leader's entries
    /// were taken. A gated answer counts towards no floor; the node asks again.
    #[test]
    fn a_gated_peer_s_answer_makes_no_floor() {
        let vote = |term, node, committed: bool| {
            let v = openraft::Vote::new(term, node);
            if committed {
                openraft::Vote::new_committed(term, node)
            } else {
                v
            }
        };
        let (x, c) = (vote(0, 2, false), vote(4, 3, true));
        let answers = [(x, None, true), (c, Some(9), false), (c, Some(9), false)];
        assert_eq!(told(&answers, 4, 5), None, "a floor from a gated answer");
        // the same answers with the gated one's flag off: half the cluster, and a floor
        let ungated = [(x, None, false), (c, Some(9), false), (c, Some(9), false)];
        assert_eq!(
            told(&ungated, 4, 5),
            Some(Gate::Floor {
                floor: c,
                leader: None
            })
        );
        // every node gated (a first start of the whole cluster): a first start, no floor
        let fresh = [
            (vote(0, 2, false), None, true),
            (vote(0, 3, false), None, true),
        ];
        assert_eq!(told(&fresh, 2, 3), Some(Gate::Open));
        // one heard, too few answers: ask again
        assert_eq!(told(&[(c, Some(9), false)], 4, 5), None);
        // none heard, but not every node answered: no first start yet
        let pristine = (vote(0, 2, false), Some(0), false);
        assert_eq!(
            told(&[pristine], 2, 3),
            None,
            "a first start on one answer of two"
        );
        assert_eq!(
            told(&[pristine, pristine], 2, 3),
            Some(Gate::Fresh(vote(0, 2, false)))
        );
    }

    /// Why: the floor is the rule that keeps a rejoining node's lost vote from counting for a
    /// leader deposed before the wipe (WipedVoter's gate). A node behind it takes no vote at
    /// all, and entries from the leader that cleared it alone, older or newer leaders not; at
    /// a first start, votes and entries at the floor and above, none below.
    #[test]
    fn a_gated_node_takes_only_what_its_gate_lets_through() {
        let v = |term, node| openraft::Vote::new_committed(term, node);
        let (floor, l) = (v(4, 3), v(5, 1));
        let cleared = Gate::Floor {
            floor,
            leader: Some(l),
        };
        assert!(admitted(cleared, &l, false), "the leader that cleared it");
        assert!(!admitted(cleared, &l, true), "a vote while rejoining");
        for other in [v(4, 3), v(5, 2), v(6, 1)] {
            assert!(!admitted(cleared, &other, false), "entries of {other}");
        }
        for shut in [
            Gate::Shut,
            Gate::Floor {
                floor,
                leader: None,
            },
        ] {
            assert!(
                !admitted(shut, &l, false) && !admitted(shut, &l, true),
                "{shut:?}"
            );
        }
        let fresh = Gate::Fresh(floor);
        assert!(admitted(fresh, &floor, true) && admitted(fresh, &l, false));
        let below = v(3, 9);
        assert!(!admitted(fresh, &below, true) && !admitted(fresh, &below, false));
        assert!(admitted(Gate::Open, &below, true));
    }

    /// Why: a leader whose replication to a rejoining node went further than its log hands
    /// its leadership on, to a voter that can take it: not itself, and not the node rejoining,
    /// which neither votes nor stands (the library then waits an election timeout and steps
    /// down, and may lead again).
    #[test]
    fn a_leader_hands_its_leadership_to_a_voter_that_can_take_it() {
        let voters = BTreeSet::from([1, 2, 3]);
        assert_eq!(handoff(&voters, 1, 2), Some(3));
        assert_eq!(handoff(&voters, 3, 1), Some(2));
        assert_eq!(handoff(&BTreeSet::from([1, 2]), 1, 2), None);
    }

    /// Why: of the leaders that answer `Clear`, the node takes the newest at its floor: an
    /// older one is a leader deposed since, whose entries a newer leader overwrites.
    #[test]
    fn a_rejoining_node_is_cleared_by_the_newest_leader_at_its_floor() {
        let v = |term, node| openraft::Vote::new_committed(term, node);
        let floor = v(4, 3);
        assert_eq!(clearer([v(5, 1), v(7, 2), v(6, 3)], floor), Some(v(7, 2)));
        assert_eq!(clearer([v(3, 1), v(4, 3)], floor), Some(v(4, 3)));
        assert_eq!(clearer([v(3, 1)], floor), None);
    }

    #[test]
    fn another_format_or_v1_dir_is_refused() {
        // format-1 directory (`log` or `snapshot` file) is refused loudly
        for legacy in ["log", "snapshot"] {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join(legacy), b"pcg-ctl\x01").unwrap();
            assert!(open_db(dir.path()).is_err(), "v1 {legacy} accepted");
        }
        // wrong or missing format key in meta table is refused loudly
        for bad in [None, Some(&[1][..]), Some(&[FORMAT + 1][..]), Some(&[][..])] {
            let dir = tempfile::tempdir().unwrap();
            let db = open_db(dir.path()).unwrap();
            let tx = db.begin_write().unwrap();
            {
                let mut m = tx.open_table(META).unwrap();
                match bad {
                    Some(v) => drop(m.insert("format", v).unwrap()),
                    None => drop(m.remove("format").unwrap()),
                }
            }
            tx.commit().unwrap();
            drop(db);
            assert!(open_db(dir.path()).is_err(), "bad format {bad:?} accepted");
        }
        // format 3 is a store marked `rejoin`, and only that: a node of format 2 refuses it
        // (it would start it as a voter) and reads every other, so a node that has rejoined
        // can be rolled back
        let dir = tempfile::tempdir().unwrap();
        let format = |db: &redb::Database| {
            let tx = db.begin_read().unwrap();
            let meta = tx.open_table(META).unwrap();
            meta.get("format").unwrap().unwrap().value().to_vec()
        };
        let db = open_db(dir.path()).unwrap();
        assert_eq!(format(&db), [2], "a new store");
        set_rejoining(&db, true).unwrap();
        assert_eq!(format(&db), [FORMAT], "a store marked rejoin");
        drop(db);
        let db = open_db(dir.path()).expect("format 3 refused");
        assert!(rejoining(&db).unwrap());
        set_rejoining(&db, false).unwrap();
        assert_eq!(format(&db), [2], "a store no longer marked");
        drop(db);
        let db = open_db(dir.path()).expect("format 2 refused");
        assert_eq!((format(&db), rejoining(&db).unwrap()), (vec![2], false));
    }

    fn log_id(term: u64, node: u64, index: u64) -> LogIdOf<Types> {
        openraft::testing::log_id::<Types>(term, node, index)
    }

    fn entry(index: u64) -> EntryOf<Types> {
        EntryOf::<Types>::new_normal(
            log_id(1, 1, index),
            Command::CreateTenant {
                id: format!("t{index}"),
            },
        )
    }

    /// Why: "ack means durable". What a node told the library is on disk (its vote, an entry,
    /// a truncation, a purge) is what a node that stops right then starts from: there is no
    /// step between the answer and the disk for a crash to fall into. Corrupt records stop
    /// the node loudly.
    #[tokio::test]
    async fn what_the_log_answered_for_is_there_after_a_stop() {
        let dir = tempfile::tempdir().unwrap();
        let vote = openraft::Vote::new(3, 2);
        {
            let db = open_db(dir.path()).unwrap();
            let mut log = Log::open(db.clone()).unwrap();
            log.save_vote(&vote).await.unwrap();
            let (flushed, on_disk) = <Types as openraft::type_config::TypeConfigExt>::oneshot();
            log.append((1..=6).map(entry), IOFlushed::signal(flushed))
                .await
                .unwrap();
            on_disk.await.unwrap().unwrap();
            log.truncate_after(Some(log_id(1, 1, 5))).await.unwrap();
            log.purge(log_id(1, 1, 2)).await.unwrap();
            // an uncommitted write transaction rolls back cleanly on drop
            let tx = db.begin_write().unwrap();
            tx.open_table(ENTRIES)
                .unwrap()
                .insert(99u64, b"{uncommitted".as_slice())
                .unwrap();
            drop(tx);
            // (no shutdown, no flush: the log is dropped as it is)
        }
        {
            let db = open_db(dir.path()).unwrap();
            let mut log = Log::open(db).unwrap();
            assert_eq!(log.read_vote().await.unwrap(), Some(vote));
            let state = log.get_log_state().await.unwrap();
            assert_eq!(state.last_purged_log_id, Some(log_id(1, 1, 2)));
            assert_eq!(state.last_log_id, Some(log_id(1, 1, 5)));
            let held = log.try_get_log_entries(0..100).await.unwrap();
            assert_eq!(held, (3..=5).map(entry).collect::<Vec<_>>());
            log.append([entry(6)], IOFlushed::noop()).await.unwrap();
        }
        {
            let db = open_db(dir.path()).unwrap();
            let held = Log::open(db)
                .unwrap()
                .try_get_log_entries(6..)
                .await
                .unwrap();
            assert_eq!(held, [entry(6)]);
        }
        // a corrupted state.redb file fails closed loudly
        {
            let path = dir.path().join("state.redb");
            let mut raw = std::fs::read(&path).unwrap();
            raw.extend_from_slice(&[0; 700]);
            std::fs::write(&path, &raw).unwrap();
            assert!(
                open_db(dir.path()).is_err(),
                "corrupted state.redb accepted"
            );
        }
        // corrupt vote, purged, or entry JSON is refused loudly on open
        for key in ["vote", "purged"] {
            let d = tempfile::tempdir().unwrap();
            let db = open_db(d.path()).unwrap();
            let tx = db.begin_write().unwrap();
            tx.open_table(META)
                .unwrap()
                .insert(key, b"{bad".as_slice())
                .unwrap();
            tx.commit().unwrap();
            assert!(Log::open(db).is_err(), "corrupt {key} accepted");
        }
        {
            let d = tempfile::tempdir().unwrap();
            let db = open_db(d.path()).unwrap();
            let tx = db.begin_write().unwrap();
            tx.open_table(ENTRIES)
                .unwrap()
                .insert(1u64, b"{bad".as_slice())
                .unwrap();
            tx.commit().unwrap();
            assert!(Log::open(db).is_err(), "corrupt entry accepted");
        }
        // a log purged to its end says so (the next entry follows the purge)
        let empty = tempfile::tempdir().unwrap();
        {
            let db = open_db(empty.path()).unwrap();
            let mut log = Log::open(db).unwrap();
            log.append([entry(1)], IOFlushed::noop()).await.unwrap();
            log.purge(log_id(1, 1, 1)).await.unwrap();
        }
        let state = Log::open(open_db(empty.path()).unwrap())
            .unwrap()
            .get_log_state()
            .await
            .unwrap();
        assert_eq!(
            (state.last_log_id, state.last_purged_log_id),
            (Some(log_id(1, 1, 1)), Some(log_id(1, 1, 1)))
        );
    }

    /// Why: a restart starts from the snapshot, since the log before it is gone. The one a
    /// node kept is the one it starts from; corrupt or incomplete snapshot data stops the node
    /// rather than start it from an empty state under a log that begins in the middle.
    #[tokio::test]
    async fn a_snapshot_is_kept_whole_and_one_that_is_not_one_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = State::default();
        state.apply(&probe::command("acme")).unwrap();
        let meta = SnapshotMetaOf::<Types> {
            last_log_id: Some(log_id(2, 1, 9)),
            last_membership: Default::default(),
        };
        {
            let db = open_db(dir.path()).unwrap();
            let mut machine = Machine::open(db).unwrap();
            assert!(machine.get_current_snapshot().await.unwrap().is_none());
            assert!(
                machine
                    .install_snapshot(&meta, b"junk".to_vec())
                    .await
                    .is_err()
            );
            machine
                .install_snapshot(&meta, state.encode())
                .await
                .unwrap();
        }
        {
            let db = open_db(dir.path()).unwrap();
            let mut again = Machine::open(db).unwrap();
            assert_eq!(
                again.applied_state().await.unwrap().0,
                Some(log_id(2, 1, 9))
            );
            assert_eq!(*again.applied.lock().state, state);
            assert_eq!(
                again
                    .get_current_snapshot()
                    .await
                    .unwrap()
                    .unwrap()
                    .snapshot,
                state.encode()
            );
            let built = again.build_snapshot().await.unwrap();
            assert_eq!((built.meta, built.snapshot), (meta.clone(), state.encode()));
        }
        // incomplete or corrupt snapshot entries in meta are refused loudly
        let meta_bytes = serde_json::to_vec(&meta).unwrap();
        let cases = [
            (Some(&b"{}"[..]), None),
            (None, Some(&b"junk"[..])),
            (Some(meta_bytes.as_slice()), Some(&b"junk"[..])),
        ];
        for (m, s) in cases {
            let d = tempfile::tempdir().unwrap();
            let db = open_db(d.path()).unwrap();
            let tx = db.begin_write().unwrap();
            {
                let mut tbl = tx.open_table(META).unwrap();
                if let Some(m) = m {
                    tbl.insert("snapshot_meta", m).unwrap();
                }
                if let Some(s) = s {
                    tbl.insert("snapshot_state", s).unwrap();
                }
            }
            tx.commit().unwrap();
            assert!(Machine::open(db).is_err(), "{m:?} {s:?}");
        }
    }

    /// Why: a node keeps the snapshot it built and the one it installed from its leader, one
    /// at a time, and never an older one over a newer: a restart starts from the one kept, and
    /// the log before the newer one is purged. A built snapshot that came while an installed
    /// one was committing checked what was kept before that commit was done, and went over it.
    /// (The disk: a lock every commit waits for, held until both snapshots wait on it.)
    #[test]
    fn a_snapshot_older_than_one_being_kept_is_never_kept_over_it() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let disk = Arc::new(std::sync::Mutex::new(()));
            let mut machine = Machine::open(open_db(dir.path()).unwrap()).unwrap();
            machine.hold = Some(disk.clone());
            let machine = Arc::new(machine);
            let meta = |index| SnapshotMetaOf::<Types> {
                last_log_id: Some(log_id(1, 1, index)),
                last_membership: Default::default(),
            };
            let (release, released) = std::sync::mpsc::channel::<()>();
            let (held, holding) = std::sync::mpsc::channel();
            let stalled = std::thread::spawn(move || {
                let _g = disk.lock().unwrap();
                held.send(()).unwrap();
                let _ = released.recv();
            });
            holding.recv().unwrap();
            let keep = |index| {
                let m = machine.clone();
                tokio::spawn(async move { m.keep(meta(index), State::default().encode()).await })
            };
            let (newer, older) = (keep(20), keep(10));
            tokio::time::sleep(Duration::from_millis(100)).await;
            drop(release);
            stalled.join().unwrap();
            newer.await.unwrap().unwrap();
            older.await.unwrap().unwrap();
            let kept = |m: &Machine| m.applied.lock().snapshot.as_ref().unwrap().0.last_log_id;
            assert_eq!(kept(&machine), Some(log_id(1, 1, 20)), "the one given out");
            let again = Machine::open(machine.db.clone()).unwrap();
            assert_eq!(kept(&again), Some(log_id(1, 1, 20)), "the one on disk");
        });
    }
}

/// The whole of it, on clusters in one process: nodes joined by a `Wire` the test cuts and
/// slows, stopped and started from their directories, under tokio's paused clock (timeouts
/// and elections take no real time; the disk is real).
#[cfg(test)]
mod model {
    use super::*;
    type Machine = super::Machine<Edition>;
    use proptest::prelude::*;
    use std::collections::{HashMap, HashSet};
    use std::sync::atomic::{AtomicU64, Ordering};

    #[derive(Default)]
    struct Net {
        nodes: Mutex<HashMap<u64, Arc<Consensus>>>,
        cut: Mutex<HashSet<(u64, u64)>>,
        delay_ms: AtomicU64,
        /// (a node, ms): the answers to what that node asks arrive this much later.
        late: Mutex<(u64, u64)>,
        /// (a node, an instant): what that node asks before then arrives then (and is
        /// answered then).
        slow: Mutex<Option<(u64, tokio::time::Instant)>>,
        /// The peers' own timeout (`Wire::send`'s `within` None), 0 none: the nodes'
        /// `rpc_timeout_ms`.
        peer_timeout_ms: AtomicU64,
    }

    impl Net {
        /// The node `to`, if it runs and the pair is not cut.
        fn reach(&self, from: u64, to: u64) -> anyhow::Result<Arc<Consensus>> {
            if self.cut.lock().contains(&(from.min(to), from.max(to))) {
                bail!("{from} and {to} are cut off");
            }
            self.nodes.lock().get(&to).cloned().context("stopped")
        }
    }

    struct Link(u64, Arc<Net>);

    impl Wire for Link {
        fn send(
            &self,
            to: u64,
            msg: Bytes,
            within: Option<Duration>,
        ) -> BoxFuture<'static, anyhow::Result<Bytes>> {
            let (from, net) = (self.0, self.1.clone());
            let peer = Duration::from_millis(net.peer_timeout_ms.load(Ordering::Relaxed));
            let within = within.or((!peer.is_zero()).then_some(peer));
            let sent = Box::pin(async move {
                // (as the nodes' connections: a message is a frame, or is not sent)
                let most = crate::proto::MAX_FRAME_BYTES - 64;
                anyhow::ensure!(msg.len() <= most, "{} bytes do not fit a frame", msg.len());
                tokio::time::sleep(Duration::from_millis(net.delay_ms.load(Ordering::Relaxed)))
                    .await;
                let slow = *net.slow.lock();
                if let Some((_, until)) = slow.filter(|s| s.0 == from) {
                    tokio::time::sleep_until(until).await;
                }
                let answer = net.reach(from, to)?.receive(from, msg).await?;
                let (asker, ms) = *net.late.lock();
                if asker == from {
                    tokio::time::sleep(Duration::from_millis(ms)).await;
                }
                net.reach(to, from)?;
                Ok(answer)
            });
            match within {
                None => sent,
                Some(t) => Box::pin(async move { tokio::time::timeout(t, sent).await? }),
            }
        }
    }

    struct Cluster {
        n: u64,
        net: Arc<Net>,
        dir: tempfile::TempDir,
        planes: Vec<Arc<Plane>>,
    }

    /// Why: a panic in the library's core left a node half alive: it answered reads, and its
    /// control plane none (failed first: the process outlived the panic). It aborts the
    /// process, which its supervisor restarts. (The case runs again as a child: the abort
    /// is the process's.)
    #[test]
    fn a_panic_in_the_core_aborts_the_process() {
        use std::os::unix::process::ExitStatusExt;
        if std::env::var_os("ICECORE_CORE_PANIC_CHILD").is_some() {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let c = Cluster::start(1).await;
                let node = c.node(1).unwrap();
                node.raft
                    .external_request(|_| panic!("a test's fault in the core"))
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_secs(10)).await;
            });
            std::process::exit(0);
        }
        let test = "consensus::model::a_panic_in_the_core_aborts_the_process";
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args([test, "--exact", "--nocapture", "--test-threads=1"])
            .env("ICECORE_CORE_PANIC_CHILD", "1")
            .env("RUST_BACKTRACE", "0")
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert_eq!(
            out.status.signal(),
            Some(libc::SIGABRT),
            "{:?} {err}",
            out.status
        );
        assert!(err.contains("the control plane's core panicked"), "{err}");
    }

    impl Cluster {
        async fn start(n: u64) -> Cluster {
            let planes = (0..n).map(|_| Arc::new(Plane::default())).collect();
            let cluster = Cluster {
                n,
                net: Arc::default(),
                dir: tempfile::tempdir().unwrap(),
                planes,
            };
            for id in 1..=n {
                cluster.open(id).await;
            }
            // (a first start forms once every node has said it is one)
            cluster.settled().await;
            cluster
        }

        /// Until no running node is gated.
        async fn settled(&self) {
            for _ in 0..600 {
                let nodes: Vec<_> = self.net.nodes.lock().values().cloned().collect();
                if nodes.iter().all(|n| *n.gate.lock() == Gate::Open) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            panic!("a node of a mended cluster is still gated");
        }

        async fn open(&self, id: u64) {
            let cfg = Config {
                id,
                dir: self.dir.path().join(id.to_string()),
                voters: (1..=self.n).collect(),
                ..Default::default()
            };
            let wire = Arc::new(Link(id, self.net.clone()));
            let node = Consensus::open(cfg, wire, self.planes[id as usize - 1].clone())
                .await
                .unwrap();
            self.net.nodes.lock().insert(id, node);
        }

        async fn stop(&self, id: u64) {
            let node = self.net.nodes.lock().remove(&id);
            if let Some(node) = node {
                node.shutdown().await;
            }
        }

        fn node(&self, id: u64) -> Option<Arc<Consensus>> {
            self.net.nodes.lock().get(&id).cloned()
        }

        /// Node `id`'s directory replaced by an empty one, and the node started on it.
        async fn wipe(&self, id: u64) {
            self.stop(id).await;
            std::fs::remove_dir_all(self.dir.path().join(id.to_string())).unwrap();
            self.open(id).await;
        }

        fn cut(&self, a: u64, b: u64) {
            self.net.cut.lock().insert((a.min(b), a.max(b)));
        }

        /// Every pair joined, every node running.
        async fn mend(&self) {
            self.net.cut.lock().clear();
            self.net.delay_ms.store(0, Ordering::Relaxed);
            for id in 1..=self.n {
                if self.node(id).is_none() {
                    self.open(id).await;
                }
            }
        }

        /// Proposes through `via` until some leader answers.
        async fn commit(&self, via: u64, c: &Command) -> Result<(), String> {
            for _ in 0..20 {
                if let Ok(answer) = self.node(via).unwrap().propose(c.clone()).await {
                    return answer;
                }
                // (the leader it knew may be stopped: an election takes a lease and more)
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            panic!("no leader in a mended cluster took {c:?}");
        }

        /// The state node `id` answers from, once it has confirmed it.
        async fn confirmed(&self, id: u64) -> Arc<State> {
            for _ in 0..20 {
                if self.node(id).unwrap().confirm().await.is_ok() {
                    return self.planes[id as usize - 1].state();
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            panic!("node {id} of a mended cluster could not confirm its copy");
        }
    }


    /// `id` stands for election now, and again until `won`: a test whose steps run within one
    /// proposal's `PATIENCE` does not wait on an election timer's random end (seconds of the
    /// test's clock with split votes, which a loaded disk then pushed past it: CI's
    /// "deadline has elapsed").
    async fn elect(c: &Cluster, id: u64, won: impl Fn() -> bool) {
        for _ in 0..200 {
            if won() {
                return;
            }
            let _ = c.node(id).unwrap().raft.trigger().elect(false).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("{id} not elected");
    }

    fn paused(test: impl Future<Output = ()>) {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        runtime
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(test)
    }

    /// Why: a commit to the control plane's log fsyncs `state.redb`, and it ran on a worker of
    /// the runtime the node answers requests on. Under a loaded disk a commit takes seconds:
    /// CI saw a gateway's appends to one node with a control plane (two workers) go
    /// unanswered for 30 s, and the stacks of loaded runs had the workers in this fsync. A
    /// commit stalled on its disk holds a blocking thread: the runtime goes on meanwhile.
    /// (The disk: a lock every commit waits for, held until the runtime says it went on, or
    /// for 5 s.)
    #[test]
    fn a_commit_stalled_on_its_disk_holds_no_worker() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let c = Cluster::start(1).await;
            c.commit(1, &acme()[0]).await.unwrap(); // (a leader, and its first commits)
            c.stop(1).await;
            let disk = Arc::new(std::sync::Mutex::new(()));
            let cfg = Config {
                id: 1,
                dir: c.dir.path().join("1"),
                voters: vec![1],
                hold_commit: Some(disk.clone()),
                ..Default::default()
            };
            let wire = Arc::new(Link(1, c.net.clone()));
            let node = Consensus::open(cfg, wire, c.planes[0].clone())
                .await
                .unwrap();
            c.net.nodes.lock().insert(1, node.clone());
            let (went_on, ran) = std::sync::mpsc::channel();
            let (held, holding) = std::sync::mpsc::channel();
            let stalled = std::thread::spawn(move || {
                let _g = disk.lock().unwrap();
                held.send(()).unwrap();
                ran.recv_timeout(Duration::from_secs(5)).is_err()
            });
            holding.recv().unwrap();
            let commit = tokio::spawn(async move { node.propose(acme()[1].clone()).await });
            tokio::time::sleep(Duration::from_millis(200)).await;
            let _ = went_on.send(());
            assert!(
                !stalled.join().unwrap(),
                "the runtime stood while a commit waited on its disk"
            );
            commit.await.unwrap().unwrap().unwrap();
        });
    }


    /// Why: a proposal whose entry was discarded and never committed (it was on a deposed
    /// leader alone) is asked again, and that ask's answer is the command's: done, not an
    /// outcome unknown (`Propose`'s `AnsweredWhenKnown`; `MC_propose_unknown` answered it so).
    #[test]
    fn an_entry_discarded_and_never_committed_is_asked_again_and_done() {
        paused(async {
            let c = Cluster::start(5).await;
            let leads = |id: u64| c.node(id).is_some_and(|n| n.leader() == Some(id));
            let mut leader = None;
            for _ in 0..200 {
                leader = (1..=5).find(|&id| leads(id));
                if leader.is_some() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let old = leader.expect("no leader");
            for id in (1..=5).filter(|&id| id != old) {
                c.cut(old, id);
            }
            // its entry on its own log alone, while the others elect another leader
            let asked = c.node(old).unwrap();
            let create = probe::command("acme");
            let answer = tokio::spawn(async move { asked.propose(create).await });
            let next = (1..=5).find(|&id| id != old).unwrap();
            elect(&c, next, || leads(next)).await;
            // the new leader's log takes the entry's place there: discarded, asked again
            c.mend().await;
            assert_eq!(answer.await.unwrap().ok(), Some(Ok(())));
            let state = c.confirmed(next).await;
            assert!(probe::seen(&state, "acme"));
            for id in 1..=5 {
                c.stop(id).await;
            }
        });
    }







    /// Why: a node whose directory was emptied takes a first start only if every other node
    /// answers its probe that it never heard from a leader (`told`, WipedVoter). A node
    /// answered from the library's metrics, which read as an empty node's until its core has
    /// read the store: opened again while the wiped node probed, it said it held nothing, and
    /// the wiped node took a first start, voted, and elected the node that lacked an entry the
    /// two others held (the history test's revocation, answered and then lost). A node answers
    /// with what its directory holds from the moment it is open.
    #[test]
    fn a_node_answers_a_probe_with_what_its_directory_holds_from_the_moment_it_is_open() {
        paused(async {
            let c = Cluster::start(3).await;
            c.commit(1, &acme()[0]).await.unwrap();
            c.confirmed(2).await;
            c.stop(2).await;
            c.open(2).await;
            let probed = c.node(1).unwrap().call::<Probed>(2, &Msg::Probe).await;
            let (vote, last, _) = probed.expect("no answer");
            let heard = vote.is_committed() || last.is_some_and(|i| i > 0);
            assert!(
                heard,
                "node 2 says it never heard from a leader: {vote}, {last:?}"
            );
            for id in 1..=3 {
                c.stop(id).await;
            }
        });
    }

    /// Why: a directory is taken for a lost one (gated, rejoining as WipedVoter's wiped node)
    /// only if it holds nothing: no vote, no entry, no purge, no snapshot. A node that voted
    /// and was stopped before any entry reached it holds a promise, and lost nothing: it is
    /// not gated. (The gate's mutant `vote || (entries && purge)` took it for lost.)
    #[test]
    fn a_directory_that_holds_only_a_vote_is_not_taken_for_a_lost_one() {
        paused(async {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("1");
            {
                let mut log = Log::open(open_db(&path).unwrap()).unwrap();
                log.save_vote(&openraft::Vote::new(3, 2)).await.unwrap();
            }
            let cfg = Config {
                id: 1,
                dir: path,
                voters: vec![1, 2, 3],
                ..Default::default()
            };
            let wire = Arc::new(Link(1, Arc::new(Net::default())));
            let node = Consensus::open(cfg, wire, Arc::new(Plane::default()))
                .await
                .unwrap();
            assert_eq!(*node.gate.lock(), Gate::Open);
            node.shutdown().await;
        });
    }

    /// Why: only a discarded entry is asked again (`propose`). A proposal that no majority
    /// takes is an outcome unknown after `PATIENCE`, as its caller is told it is: asked again,
    /// it would hold its caller twice that, past the nodes' patience for a forwarded command.
    #[test]
    fn a_proposal_no_majority_takes_is_unknown_after_patience_and_no_more() {
        paused(async {
            let c = Cluster::start(3).await;
            let leads = |id: u64| c.node(id).is_some_and(|n| n.leader() == Some(id));
            let mut leader = None;
            for _ in 0..200 {
                leader = (1..=3).find(|&id| leads(id));
                if leader.is_some() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let leader = leader.expect("no leader");
            for id in (1..=3).filter(|&id| id != leader) {
                c.stop(id).await;
            }
            let t = crate::clock::tokio_now();
            let create = probe::command("acme");
            let answer = c.node(leader).unwrap().propose(create).await;
            assert!(answer.is_err(), "{answer:?}");
            let took = crate::clock::tokio_now() - t;
            assert!(took >= PATIENCE && took < 2 * PATIENCE, "{took:?}");
            c.stop(leader).await;
        });
    }


    /// Why: the control plane's directory took no lock. A node dropped and opened again in one
    /// process while its old control plane was still stopping (it notices a quarter of a lease
    /// later), or two processes given one data directory, ran two raft instances on one log
    /// (the restart test's "no leader" on a busy runner, job 139572333217). A second open waits
    /// for the first to shut down, and refuses if it does not.
    #[test]
    fn a_second_control_plane_on_a_directory_waits_for_the_first_to_stop_or_is_refused() {
        paused(async {
            let c = Cluster::start(1).await;
            let again = |c: &Cluster| {
                let cfg = Config {
                    id: 1,
                    dir: c.dir.path().join("1"),
                    voters: vec![1],
                    ..Default::default()
                };
                let wire = Arc::new(Link(1, c.net.clone()));
                Consensus::open(cfg, wire, Arc::new(Plane::default()))
            };
            let t = crate::clock::tokio_now();
            let e = again(&c).await.err().expect("refused while the first runs");
            assert!(
                format!("{e:#}").contains("another control plane holds it"),
                "{e:#}"
            );
            // (the clock is paused: it waited exactly its time, and no step past it)
            let waited = crate::clock::tokio_now() - t;
            assert_eq!(waited, 2 * PATIENCE, "the wait before a refusal");
            // the first stops a while after the second asks: the second waits, then opens
            let first = c.node(1).unwrap();
            let stop = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(3)).await;
                first.shutdown().await;
            });
            let second = again(&c).await.expect("opened once the first stopped");
            stop.await.unwrap();
            second.shutdown().await;
        });
    }







    /// Why: `MC_wiped_known_by_vote` on the code. The entry is on the leader and the wiped
    /// node only; the two others then stand for election (the leader restarted, cut off from
    /// the third), so neither holds a committed vote when the wiped node asks. Taken for a
    /// first start, the wiped node voted for the one that lacked the entry. A log past its
    /// first entry says a leader was heard, whatever the vote says now.
    #[test]
    fn a_wiped_node_takes_no_first_start_from_nodes_that_stood_for_election() {
        paused(async {
            let c = Cluster::start(3).await;
            c.commit(1, &acme()[0]).await.unwrap();
            let l = c.node(1).unwrap().leader().unwrap();
            let [w, b] = [1, 2, 3]
                .into_iter()
                .filter(|&i| i != l)
                .collect::<Vec<_>>()[..]
            else {
                unreachable!()
            };
            let mut both = State::default();
            acme().iter().for_each(|cmd| both.apply(cmd).unwrap());
            // on the leader and w, not b
            c.cut(l, b);
            c.commit(l, &acme()[1]).await.unwrap();
            // w's directory goes; the leader restarts, cut off from b: both stand
            c.stop(w).await;
            std::fs::remove_dir_all(c.dir.path().join(w.to_string())).unwrap();
            c.stop(l).await;
            c.open(l).await;
            tokio::time::sleep(Duration::from_secs(10)).await;
            for id in [l, b] {
                use openraft::async_runtime::watch::WatchReceiver;
                let vote = c.node(id).unwrap().raft.metrics().borrow_watched().vote;
                assert!(!vote.is_committed(), "node {id} did not stand: {vote}");
            }
            c.open(w).await;
            // (once it has the leader's answer, the leader is out of its reach)
            tokio::time::sleep(Duration::from_millis(1)).await;
            c.cut(l, w);
            // whoever answers holds the key
            for _ in 0..20 {
                tokio::time::sleep(Duration::from_secs(1)).await;
                for id in [w, b] {
                    if c.node(id).unwrap().confirm().await.is_ok() {
                        let state = c.planes[id as usize - 1].state();
                        assert_eq!(*state, both, "node {id} answers without the entry");
                    }
                }
            }
            c.mend().await;
            c.settled().await;
            for id in [1, 2, 3] {
                assert_eq!(*c.confirmed(id).await, both, "node {id}");
            }
        });
    }

    /// Why: a rejoin's handler can outlive its leadership (its future dropped at `PATIENCE`,
    /// the change it asked for going on in the library). One that read "a voter" under an
    /// earlier leadership and demotes after another leader promoted the node leaves it a
    /// learner for good, its gauge at 0. A change is made only under the leader it was read
    /// under.
    #[test]
    fn a_rejoin_read_under_an_earlier_leader_changes_no_membership() {
        paused(async {
            use openraft::async_runtime::watch::WatchReceiver;
            use openraft::vote::RaftLeaderId;
            let c = Cluster::start(3).await;
            c.commit(1, &acme()[0]).await.unwrap();
            let l = c.node(1).unwrap().leader().unwrap();
            let vote = c.node(l).unwrap().raft.metrics().borrow_watched().vote;
            let stale = vote.leader_id().to_committed();
            // another leadership: the leader restarted
            c.stop(l).await;
            tokio::time::sleep(Duration::from_secs(3)).await;
            c.open(l).await;
            c.commit(l, &acme()[1]).await.unwrap();
            let n = c.node(l).unwrap().leader().unwrap();
            let v = [1, 2, 3].into_iter().find(|&i| i != n).unwrap();
            let leader = c.node(n).unwrap();
            let membership = || {
                leader
                    .raft
                    .metrics()
                    .borrow_watched()
                    .membership_config
                    .clone()
            };
            let before = membership();
            // (a handler stopped half way leaves the node a learner: none of its steps may be
            // taken, so the membership is the one it was)
            assert!(leader.rejoin_at(v, true, stale).await.is_err());
            tokio::time::sleep(Duration::from_secs(1)).await;
            let after = membership();
            assert_eq!(
                after.log_id(),
                before.log_id(),
                "a stale rejoin changed the membership"
            );
            // a node that does not lead, asked under its own leader, does nothing either
            let f = c.node(v).unwrap();
            let current = f
                .raft
                .metrics()
                .borrow_watched()
                .vote
                .leader_id()
                .to_committed();
            assert_eq!(f.rejoin_at(n, false, current).await.unwrap(), None);
            assert_eq!(f.rejoin_at(n, true, current).await.unwrap(), None);
            assert_eq!(
                membership().log_id(),
                before.log_id(),
                "a follower changed it"
            );
        });
    }

    /// Why: the library's transfer path stands for election whatever `enable_elect` says,
    /// so a node rejoining must refuse a hand-off itself: one that took it would lead with a
    /// log it does not hold (of five with two wiped, `handoff` can name a node the leader
    /// cleared). And a hand-off is taken only from the leader that sends it: any peer could
    /// otherwise depose a live leader at will.
    #[test]
    fn a_hand_off_is_refused_by_a_rejoining_node_and_taken_only_from_its_leader() {
        paused(async {
            use openraft::async_runtime::watch::WatchReceiver;
            let c = Cluster::start(3).await;
            c.commit(1, &acme()[0]).await.unwrap();
            let l = c.node(1).unwrap().leader().unwrap();
            let [t, o] = [1, 2, 3]
                .into_iter()
                .filter(|&i| i != l)
                .collect::<Vec<_>>()[..]
            else {
                unreachable!()
            };
            let m = c.node(l).unwrap().raft.metrics().borrow_watched().clone();
            let req = || {
                let req = TransferLeaderRequest::<Types>::new(m.vote, t, m.last_applied);
                encode(&Msg::Transfer(req))
            };
            let target = c.node(t).unwrap();
            // sent by another than the leader it names: refused, and nothing changes
            let e = target
                .receive(o, req())
                .await
                .expect_err("taken from another");
            assert!(format!("{e:#}").contains("hands on"), "{e:#}");
            // a node rejoining, cleared by that very leader: refused too
            *target.gate.lock() = Gate::Floor {
                floor: m.vote,
                leader: Some(m.vote),
            };
            assert!(
                target.receive(l, req()).await.is_err(),
                "a rejoining node took it"
            );
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(target.leader(), Some(l), "{t} took the leadership");
            // open again: taken from the leader, and it leads
            *target.gate.lock() = Gate::Open;
            target
                .receive(l, req())
                .await
                .expect("refused by an open node");
            let led = target.raft.wait(Some(Duration::from_secs(1)));
            assert!(
                led.metrics(|m| m.current_leader == Some(t), "led")
                    .await
                    .is_ok()
            );
        });
    }

    /// Why: a rejoin demotes the node it names, and a clear tells a leader that node's log
    /// went back. Asked by any peer for another (a late or replayed message), a healthy voter
    /// could be made a learner, for good if the handler is dropped after the demotion. A
    /// node asks them for itself alone.
    #[test]
    fn a_rejoin_or_a_clear_is_taken_only_from_the_node_it_names() {
        paused(async {
            use openraft::async_runtime::watch::WatchReceiver;
            let c = Cluster::start(3).await;
            c.commit(1, &acme()[0]).await.unwrap();
            let l = c.node(1).unwrap().leader().unwrap();
            let [x, y] = [1, 2, 3]
                .into_iter()
                .filter(|&i| i != l)
                .collect::<Vec<_>>()[..]
            else {
                unreachable!()
            };
            let leader = c.node(l).unwrap();
            let before = leader
                .raft
                .metrics()
                .borrow_watched()
                .membership_config
                .clone();
            for msg in [Msg::Rejoin(x), Msg::Clear(x, None)] {
                let e = leader
                    .receive(y, encode(&msg))
                    .await
                    .expect_err("taken from another");
                assert!(format!("{e:#}").contains("asks for"), "{e:#}");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            let after = leader
                .raft
                .metrics()
                .borrow_watched()
                .membership_config
                .clone();
            assert_eq!(after.log_id(), before.log_id(), "the membership changed");
        });
    }

    /// Why: a leader that cannot clear a rejoining node hands its leadership on. The hand-off
    /// must reach the voter it names: the network had no `transfer_leader`, the library's call
    /// was Unreachable, and the next leader was whoever's election timer ran out first, half
    /// a second of refused writes and more (the election range is 250 to 500 ms). Asked, the
    /// voter it names leads within a tenth of that.
    #[test]
    fn a_leader_that_cannot_clear_a_node_hands_its_leadership_to_the_voter_it_names() {
        paused(async {
            let c = Cluster::start(3).await;
            c.commit(1, &acme()[0]).await.unwrap();
            let l = c.node(1).unwrap().leader().unwrap();
            let w = [1, 2, 3].into_iter().find(|&i| i != l).unwrap();
            let to = handoff(&BTreeSet::from([1, 2, 3]), l, w).unwrap();
            // (w's log as a wiped node's: nothing, where the leader's replication went further)
            assert_eq!(c.node(l).unwrap().clear_local(w, None).await, None);
            let said = c.node(l).unwrap().diagnosis();
            assert!(said.contains("handoffs 1"), "{said}");
            let t = crate::clock::tokio_now();
            let target = c.node(to).unwrap();
            let led = target.raft.wait(Some(Duration::from_millis(500)));
            let led = led
                .metrics(
                    |m| m.current_leader == Some(to) && m.state.is_leader(),
                    "led",
                )
                .await;
            assert!(led.is_ok(), "{to} does not lead");
            let took = crate::clock::tokio_now() - t;
            assert!(took < Duration::from_millis(25), "{to} led after {took:?}");
        });
    }

    /// Why: a node of a first start whose probe round ends after the others formed rejoins
    /// as a learner, and the cluster tolerates one failure fewer until a leader promotes it
    /// (`MC_wiped_late`). The leader's replication to it had backed off while it refused
    /// appends, gated, and the leader waited out the backoff after clearing it: about 0.9 s.
    /// Cleared, its replication goes at once: promoted within a fifth of that.
    #[test]
    fn a_late_node_of_a_first_start_is_promoted_at_once_once_cleared() {
        paused(async {
            let n = 3;
            let planes = (0..n).map(|_| Arc::new(Plane::default())).collect();
            let c = Cluster {
                n,
                net: Arc::default(),
                dir: tempfile::tempdir().unwrap(),
                planes,
            };
            *c.net.slow.lock() = Some((n, crate::clock::tokio_now() + Duration::from_millis(700)));
            for id in 1..=n {
                c.open(id).await;
            }
            let late = c.node(n).unwrap();
            for _ in 0..10_000 {
                if *late.gate.lock() != Gate::Shut {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let gate = *late.gate.lock();
            assert!(
                matches!(gate, Gate::Floor { .. }),
                "not a late node: {gate:?}"
            );
            let t = crate::clock::tokio_now();
            while late.rejoining() {
                assert!(
                    (crate::clock::tokio_now() - t) < Duration::from_secs(5),
                    "never promoted"
                );
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            assert!(
                (crate::clock::tokio_now() - t) < Duration::from_millis(180),
                "promoted after {:?}",
                (crate::clock::tokio_now() - t)
            );
            // (what a test whose plane did not form prints: one round cleared it, and the
            // rejoin it asked for promoted it)
            let said = late.diagnosis();
            let ok = [
                "clears 1 unclear 0 rejoins_failed 0",
                "gate Open",
                "learners []",
            ];
            assert!(ok.iter().all(|w| said.contains(w)), "{said}");
        });
    }


    /// Why: a follower that held the log is wiped and starts on nothing, with no fault
    /// beside it. The leader's replication to it went further than its log does now: cleared
    /// as it was, the leader would see the log go back, where the library stops. Clear hands
    /// the leadership on instead, and the node rejoins.
    #[test]
    fn a_caught_up_follower_wiped_rejoins() {
        paused(async {
            let c = Cluster::start(3).await;
            let mut both = State::default();
            for cmd in acme() {
                c.commit(1, &cmd).await.unwrap();
                both.apply(&cmd).unwrap();
            }
            let l = c.node(1).unwrap().leader().unwrap();
            let w = [1, 2, 3].into_iter().find(|&i| i != l).unwrap();
            assert_eq!(*c.confirmed(w).await, both, "caught up before the wipe");
            c.wipe(w).await;
            // (what `icecore_control_rejoining` reads: a voter again only once settled)
            assert!(c.node(w).unwrap().rejoining(), "a wiped node not rejoining");
            c.settled().await;
            assert!(
                !c.node(w).unwrap().rejoining(),
                "rejoining after its rejoin"
            );
            for id in [1, 2, 3] {
                assert_eq!(*c.confirmed(id).await, both, "node {id}");
            }
        });
    }

    /// Why: in a cluster of two, the leader has no other voter to hand its leadership to,
    /// and the wiped node votes for no one: it is the leader's replication that starts again
    /// from nothing, once (`allow_next_revert`), and the node rejoins.
    #[test]
    fn a_wiped_node_of_two_rejoins() {
        paused(async {
            let c = Cluster::start(2).await;
            let mut both = State::default();
            for cmd in acme() {
                c.commit(1, &cmd).await.unwrap();
                both.apply(&cmd).unwrap();
            }
            let l = c.node(1).unwrap().leader().unwrap();
            let w = 3 - l;
            assert_eq!(*c.confirmed(w).await, both, "caught up before the wipe");
            c.wipe(w).await;
            c.settled().await;
            for id in [1, 2] {
                assert_eq!(*c.confirmed(id).await, both, "node {id}");
            }
        });
    }

    /// Two commands to begin with: a tenant and its key, or in Core two lists of a node.
    fn acme() -> [Command; 2] {
        let second = probe::command("bolt");
        [probe::command("acme"), second]
    }


    /// Why: a node that missed more than the log holds can only catch up by the state
    /// itself, sent in one message. The largest state there can be must fit that message,
    /// or the node never catches up and every try drops the connection its replication
    /// shares; and bytes that are no state must be refused as a message, not handed to the
    /// library as a snapshot it fails on for good.
    #[test]
    fn a_full_state_reaches_a_node_far_behind_in_one_message() {
        paused(async {
            let mut state = State::default();
            for n in 0..200_000 {
                let id = format!("{n:032}");
                if state.apply(&Command::CreateTenant { id }).is_err() {
                    break;
                }
            }
            let cluster = Cluster::start(1).await;
            let net = cluster.net.clone();
            let mut leader = Peer {
                to: 1,
                // (the test's wire answers only between nodes that run)
                wire: Arc::new(Link(1, net)),
            };
            let (vote, option) = (
                openraft::Vote::new_committed(7, 2),
                RPCOption::new(Duration::from_secs(5)),
            );
            let meta = SnapshotMetaOf::<Types> {
                last_log_id: Some(openraft::testing::log_id::<Types>(7, 2, 90_000)),
                last_membership: Default::default(),
            };
            let closed = std::future::pending::<ReplicationClosed>;
            let junk = Snapshot {
                meta: meta.clone(),
                snapshot: b"junk".to_vec(),
            };
            let refused = leader.full_snapshot(vote, junk, closed(), option.clone());
            assert!(refused.await.is_err(), "junk was taken for a state");
            let snapshot = Snapshot {
                meta,
                snapshot: state.encode(),
            };
            let sent = leader.full_snapshot(vote, snapshot, closed(), option);
            sent.await.expect("the state did not reach the node");
            let node = cluster.node(1).unwrap();
            node.raft
                .wait(Some(PATIENCE))
                .applied_index_at_least(Some(90_000), "the snapshot")
                .await
                .unwrap();
            assert_eq!(*node.applied.lock().state, state);
            node.shutdown().await;
        });
    }

    /// Why: a revoked key must stop everywhere within the lease (the KeyLease model in crates/models/src/control.rs).
    /// Why: a follower forwards a command to the leader, which answers once it is committed.
    /// A commit slower than the peers' own timeout (a loaded control disk) must still be
    /// answered: a forward waits `PATIENCE` (`Wire::send`'s `within`), not the peer timeout
    /// (CI: "rpc timeout after 500ms" for every command through a follower).
    #[test]
    fn a_command_forwarded_waits_past_the_peer_timeout() {
        paused(async {
            let cluster = Cluster::start(3).await;
            assert_eq!(cluster.commit(1, &acme()[0]).await, Ok(()));
            let leader = cluster.node(1).unwrap().leader().unwrap();
            let follower = leader % 3 + 1;
            cluster.net.peer_timeout_ms.store(500, Ordering::Relaxed);
            *cluster.net.late.lock() = (follower, 1_500);
            let node = cluster.node(follower).unwrap();
            let answer = node.propose(acme()[1].clone()).await;
            *cluster.net.late.lock() = (0, 0);
            assert_eq!(answer.map_err(|e| e.to_string()), Ok(Ok(())));
        });
    }

    /// Why: the library gives each of its messages a deadline (a vote the election timeout's
    /// low end, an append the heartbeat), and a vote is answered only once its voter has
    /// committed it: a voter's answer slower than the peers' own timeout is still one the
    /// election may count. Sent with the peers' timeout instead (500 ms in the cluster
    /// tests), every vote of a loaded runner's disk was cut short, and no node of five led a
    /// term in 30 s (CI's audit test, its gauges: no term led, none rejoining). And the wire's
    /// deadline, not the library's, must end a call that heard nothing: only then does the
    /// wire drop a stalled link (`peer_raw_within`, whose deadline is `within` and the bytes'
    /// time on top), which a call the library dropped first never did, and a black-holed
    /// peer stayed unreachable to the control plane.
    #[test]
    fn a_message_of_the_library_ends_at_the_wire_s_deadline_within_the_library_s() {
        /// A wire that hears nothing: it fails a call at its own deadline (`within` and a
        /// millisecond, as `rpc::deadline` adds the bytes' time), and then drops its link.
        struct Silent(Arc<Mutex<Vec<Option<Duration>>>>, Arc<AtomicU64>);
        impl Wire for Silent {
            fn send(
                &self,
                _: u64,
                _: Bytes,
                within: Option<Duration>,
            ) -> BoxFuture<'static, anyhow::Result<Bytes>> {
                self.0.lock().push(within);
                let dropped = self.1.clone();
                Box::pin(async move {
                    let within = within.context("no deadline")?;
                    tokio::time::sleep(within + Duration::from_millis(1)).await;
                    dropped.fetch_add(1, Ordering::Relaxed);
                    anyhow::bail!("nothing heard: the link is dropped")
                })
            }
        }
        paused(async {
            let (seen, dropped) = (Arc::new(Mutex::new(vec![])), Arc::new(AtomicU64::new(0)));
            let peer = Peer {
                to: 2,
                wire: Arc::new(Silent(seen.clone(), dropped.clone())),
            };
            let vote = RPCOption::new(Duration::from_millis(1000));
            assert!(peer.call::<()>(Bytes::new(), vote).await.is_err());
            assert_eq!(*seen.lock(), [Some(Duration::from_millis(750))]);
            assert_eq!(
                dropped.load(Ordering::Relaxed),
                1,
                "the link was not dropped"
            );
        });
    }

    /// Why: commits of the log and the vote can be under way at once (a vote's, and an
    /// append's queued behind it in `state.redb`): the first to end must not make the other
    /// look done, or `diagnosis` says no commit is waited for while one still is.
    #[test]
    fn a_commit_still_under_way_is_said_when_another_ends() {
        let c = Arc::new(Commits::default());
        assert_eq!(c.since(), None);
        let first = c.start();
        let since = c.since();
        std::thread::sleep(Duration::from_millis(5));
        let second = c.start();
        assert_eq!(c.since(), since, "the oldest under way");
        // (and its age is the second's, not the first's: commits that overlap in a chain, a
        // busy disk's, do not read as one wait from the chain's first)
        std::thread::sleep(Duration::from_millis(5));
        let third = c.start();
        drop(first);
        let left = c.since().expect("the second is still under way");
        assert!(left > since.unwrap(), "the first's start, which ended");
        drop(second);
        assert!(c.since().unwrap() > left, "the third's start");
        drop(third);
        assert_eq!(c.since(), None);
    }

    /// Why: the library waits for a commit (a vote's, an entry's) before it does anything else,
    /// the timer of its next election too, and a voter answers once its vote is on disk. So
    /// while a voter's disk stalls, an election that needs it does not end: the voter says the
    /// commit it waits for, and the candidate does not lead (CI's audit test's
    /// third dump, on a loaded runner: five nodes so for the test's 30 s). Once the disk is
    /// back, the candidate leads. (The leader is stopped, and the voter stands for no election
    /// of its own: only the candidate's election can end.)
    #[test]
    fn an_election_waits_out_a_stalled_disk_and_then_ends() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let n = 3;
            let c = Cluster {
                n,
                net: Arc::default(),
                dir: tempfile::tempdir().unwrap(),
                planes: (0..n).map(|_| Arc::new(Plane::default())).collect(),
            };
            let disks: Vec<_> = (0..n)
                .map(|_| Arc::new(std::sync::Mutex::new(())))
                .collect();
            for id in 1..=n {
                let cfg = Config {
                    id,
                    dir: c.dir.path().join(id.to_string()),
                    voters: (1..=n).collect(),
                    hold_commit: Some(disks[id as usize - 1].clone()),
                    ..Default::default()
                };
                let wire = Arc::new(Link(id, c.net.clone()));
                let node = Consensus::open(cfg, wire, c.planes[id as usize - 1].clone());
                let node = node.await.unwrap();
                c.net.nodes.lock().insert(id, node);
            }
            let leads = |id: u64| c.node(id).is_some_and(|n| n.leader() == Some(id));
            let t = crate::clock::now();
            let leader = loop {
                if let Some(l) = (1..=n).find(|&i| leads(i)) {
                    break l;
                }
                assert!(
                    crate::clock::elapsed(t) < Duration::from_secs(30),
                    "no leader"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            };
            // (every node holds the membership and an entry committed: either can stand)
            let formed = |i: u64| {
                let d = c.node(i).unwrap().diagnosis();
                d.contains("voters [1, 2, 3]") && d.contains("committed Some(")
            };
            while !(1..=n).all(formed) {
                assert!(
                    crate::clock::elapsed(t) < Duration::from_secs(30),
                    "not formed"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let others: Vec<u64> = (1..=n).filter(|&i| i != leader).collect();
            let (cand, voter) = (others[0], others[1]);
            c.node(voter).unwrap().raft.runtime_config().elect(false);
            c.stop(leader).await;
            // the voter's disk stalls, and the candidate stands until the voter granted it its
            // vote, which the voter waits to commit
            let disk = disks[voter as usize - 1].clone();
            let (go, wait) = std::sync::mpsc::channel::<()>();
            let (held, holding) = std::sync::mpsc::channel();
            let stall = std::thread::spawn(move || {
                let _g = disk.lock().unwrap();
                held.send(()).unwrap();
                let _ = wait.recv();
            });
            holding.recv().unwrap();
            let said = || [cand, voter].map(|i| c.node(i).unwrap().diagnosis());
            c.node(cand)
                .unwrap()
                .raft
                .trigger()
                .elect(false)
                .await
                .unwrap();
            let t = crate::clock::now();
            while !said()[1].contains("committing Some(") {
                assert!(
                    crate::clock::elapsed(t) < Duration::from_secs(30),
                    "{:#?}",
                    said()
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let t = crate::clock::now();
            while crate::clock::elapsed(t) < Duration::from_secs(2) {
                assert!(
                    !leads(cand),
                    "it leads while its voter's disk stalls: {:#?}",
                    said()
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            go.send(()).unwrap();
            stall.join().unwrap();
            let t = crate::clock::now();
            while !leads(cand) {
                assert!(
                    crate::clock::elapsed(t) < Duration::from_secs(30),
                    "{:#?}",
                    said()
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });
    }

    /// Why: a vote is committed (an fsync) by its candidate and by each voter before it is
    /// answered, so an election takes two commits at least. With the leader stopped and every
    /// commit of the others 400 ms (a loaded control disk), a leader must still be elected
    /// within the default timing (`Config::default`, the node's `control_election_ms`). (CI's
    /// audit test: "no leader" for 20 s after the leader was cut. With the library's 250 to
    /// 500 ms elections, every candidacy ended before its votes were back: no leader in 30 s;
    /// at 200 ms a commit, one in 1.6 s.)
    #[test]
    fn a_leader_is_elected_while_every_commit_is_slower_than_the_election_timeout() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let c = Cluster::start(3).await;
            assert_eq!(c.commit(1, &acme()[0]).await, Ok(()));
            let leader = c.node(1).unwrap().leader().unwrap();
            let disks: Vec<_> = (0..3)
                .map(|_| Arc::new(std::sync::Mutex::new(())))
                .collect();
            let others: Vec<u64> = (1..=3).filter(|&i| i != leader).collect();
            let t0 = crate::clock::now();
            for &id in &others {
                c.stop(id).await;
                // (its database is let go once the library's tasks holding it have ended)
                let node = loop {
                    let cfg = Config {
                        id,
                        dir: c.dir.path().join(id.to_string()),
                        voters: vec![1, 2, 3],
                        hold_commit: Some(disks[id as usize - 1].clone()),
                        ..Default::default()
                    };
                    let wire = Arc::new(Link(id, c.net.clone()));
                    match Consensus::open(cfg, wire, c.planes[id as usize - 1].clone()).await {
                        Ok(n) => break n,
                        Err(e) => {
                            assert!(crate::clock::elapsed(t0) < Duration::from_secs(5), "{e:#}")
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                };
                c.net.nodes.lock().insert(id, node);
            }
            c.net.peer_timeout_ms.store(500, Ordering::Relaxed);
            c.stop(leader).await;
            let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
            // each disk of the two held 400 ms of every 401: a commit waits up to 400 ms
            let slow: Vec<_> = (others.iter())
                .map(|&id| {
                    let (d, s) = (disks[id as usize - 1].clone(), stop.clone());
                    std::thread::spawn(move || {
                        while !s.load(Ordering::Relaxed) {
                            let g = d.lock().unwrap();
                            std::thread::sleep(Duration::from_millis(400));
                            drop(g);
                            std::thread::sleep(Duration::from_millis(1));
                        }
                    })
                })
                .collect();
            let t = crate::clock::now();
            let mut led = None;
            while crate::clock::elapsed(t) < Duration::from_secs(30) {
                led = others
                    .iter()
                    .find(|&&i| c.node(i).unwrap().leader() == Some(i))
                    .copied();
                if led.is_some() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            stop.store(true, Ordering::Relaxed);
            slow.into_iter().for_each(|t| t.join().unwrap());
            assert!(led.is_some(), "no leader in {:?}", crate::clock::elapsed(t));
        });
    }


    proptest! {
        #![proptest_config(ProptestConfig { cases: 64, ..ProptestConfig::default() })]

        /// Why: `receive` is given whatever arrived on a peer's connection. Bytes that are not
        /// a message of this version must be an error for that peer, never a panic of the
        /// node, and never taken for a message.
        #[test]
        fn bytes_that_are_no_message_are_an_error(junk in prop::collection::vec(any::<u8>(), 0..200), version in (0u8..).prop_filter("another version", |v| *v != WIRE)) {
            paused(async {
                let cluster = Cluster::start(1).await;
                let node = cluster.node(1).unwrap();
                assert!(node.receive(2, junk.clone().into()).await.is_err());
                assert!(node.receive(2, [&[WIRE][..], &junk].concat().into()).await.is_err());
                let mut other = encode(&Msg::ReadIndex).to_vec();
                assert!(node.receive(2, other.clone().into()).await.is_ok());
                other[0] = version;
                assert!(node.receive(2, other.into()).await.is_err(), "another version's message was taken");
                node.shutdown().await;
            });
        }
    }

    /// Why: the library's own statement of what it needs from a log store and a state machine
    /// (what is read back after a write, a truncation, a purge, a snapshot), run on these.
    #[test]
    fn the_library_s_storage_suite_passes_on_this_log_and_state_machine() {
        struct Stores;
        impl openraft::testing::log::StoreBuilder<Types, Log, Machine, tempfile::TempDir> for Stores {
            async fn build(
                &self,
            ) -> Result<(tempfile::TempDir, Log, Machine), openraft::StorageError<Types>>
            {
                let dir = tempfile::tempdir().unwrap();
                let db = open_db(dir.path()).unwrap();
                let (log, machine) = (Log::open(db.clone()).unwrap(), Machine::open(db).unwrap());
                Ok((dir, log, machine))
            }
        }
        paused(async {
            openraft::testing::log::Suite::test_all(Stores)
                .await
                .unwrap()
        });
    }
}
