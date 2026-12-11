//! Group commit on top of `icecore-storage`.
//!
//! One OS thread owns the segment log. Every append queued while the previous group's
//! `fdatasync` runs joins the next group, so syncs per second are bounded by the disk, not
//! by the request rate. With write caching (`Config::flush_delay_ms`) the caller writes its batch
//! under the log's lock and has its LSN at once; the thread only runs the deferred fsync when it
//! falls due (idle or not), without the lock. Retention (the cleaner's copies and the drop of
//! old segments) runs on the same thread. A caller never waits for a slow step: a batch that
//! rolls the segment, and every batch submitted while the thread rolls or runs retention, is
//! queued to the thread (`Wal::gate`), in submit order. What is queued to the thread is logged a
//! tenant at a time in byte-fair turns (`Fair`): a tenant's backlog of several groups does not
//! stand before another tenant's batch, and a writer log's batches keep their order. A storage fault
//! (`icecore_storage::Error::Fatal`) sets `fatal`: every later append fails, and the node
//! must restart and recover.

use crate::metrics::Histogram;
use crate::proto::{Batch, encode_log_key, encode_replacing_key};
use anyhow::{Result, bail};
#[cfg(not(all(test, shuttle)))]
use parking_lot::{Mutex, MutexGuard};
use icecore_storage::record::Meta;
use icecore_storage::{Config, Lsn, Reader, Sealed};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
// The hand-off between callers and the WAL thread: shuttle's in `model_shuttle`, which runs the
// real threads under its schedules.
#[cfg(all(test, shuttle))]
use model_shuttle::sync::{Mutex, MutexGuard, mpsc, thread};
#[cfg(not(all(test, shuttle)))]
use std::{sync::mpsc, thread};
use tokio::sync::oneshot;

/// Largest group handed to the log at once.
const MAX_GROUP_BYTES: usize = 16 << 20;

/// What a tenant takes of the groups before the next tenant's turn.
const QUANTUM: usize = 64 << 10;

/// The tenant a stream's bytes count to in the commit group: its name up to the first `/` (the
/// prefix a token or a stream class names, `acme/*`).
fn tenant(stream: &str) -> &str {
    stream.split_once('/').map_or(stream, |(t, _)| t)
}

/// What is queued for the log, a queue per tenant, taken in byte-fair turns (deficit round
/// robin): each tenant in the ring takes up to its credit, a `QUANTUM` more each turn. A tenant
/// alone takes everything; of two with a backlog neither is ahead of the other by more than a
/// quantum and a batch. `WalGate` (`crates/models/src/wal.rs`): a turn takes the head of a tenant's queue
/// (`HeadOnly`), so a writer log's batches stay in order.
/// Limitation: a batch still waits for the group being written, up to `MAX_GROUP_BYTES` of
/// another tenant's; cap a group while several tenants wait if the neighbour test on real
/// disks shows that wait.
struct Fair<T> {
    queues: HashMap<Arc<str>, Turn<T>>,
    /// The items held, of every tenant.
    len: usize,
    /// The tenants with something queued, the next to take first.
    ring: VecDeque<Arc<str>>,
}

struct Turn<T> {
    credit: usize,
    items: VecDeque<(usize, T)>,
}

impl<T> Fair<T> {
    fn new() -> Fair<T> {
        Fair {
            queues: HashMap::new(),
            len: 0,
            ring: VecDeque::new(),
        }
    }

    fn is_empty(&self) -> bool {
        self.ring.is_empty()
    }

    fn push(&mut self, cost: usize, item: T, tenant: impl Fn(&T) -> &str) {
        self.len += 1;
        if let Some(q) = self.queues.get_mut(tenant(&item)) {
            return q.items.push_back((cost, item));
        }
        let tenant: Arc<str> = tenant(&item).into();
        self.ring.push_back(tenant.clone());
        let turn = Turn {
            credit: QUANTUM,
            items: VecDeque::from([(cost, item)]),
        };
        self.queues.insert(tenant, turn);
    }

    /// The next group: what fits `room` in turn order, one item at least.
    fn take(&mut self, room: usize) -> Vec<T> {
        let mut group = Vec::new();
        let mut size = 0;
        while let Some(tenant) = self.ring.front() {
            let q = (self.queues.get_mut(tenant)).expect("a queue for each tenant in the ring");
            match q.items.front() {
                Some(&(cost, _)) if cost <= q.credit => {
                    if !group.is_empty() && size + cost > room {
                        break;
                    }
                    q.credit -= cost;
                    size += cost;
                    group.extend(q.items.pop_front().map(|(_, item)| item));
                }
                Some(_) => {
                    q.credit += QUANTUM;
                    self.ring.rotate_left(1);
                }
                None => {
                    self.queues.remove(tenant);
                    self.ring.pop_front();
                }
            }
        }
        self.len -= group.len();
        group
    }
}

#[derive(Default, Debug)]
pub struct WalStats {
    /// Test hooks: how long the WAL thread takes on its way to wait for the next request (a
    /// busy machine), and a lock a retention step takes once the gate is up, before the log's
    /// (a test holds the step there).
    #[cfg(any(test, feature = "test-util"))]
    pub park_delay_ms: AtomicU64,
    #[cfg(any(test, feature = "test-util"))]
    pub step: Mutex<()>,
    /// Test hook: a lock the WAL thread takes before each group commit (a test holds it to
    /// keep the local write pending).
    #[cfg(any(test, feature = "test-util"))]
    pub commit: Mutex<()>,
    /// The commit delay's waits begun, and those that ran to their end (`Delay`):
    /// `icecore_commit_delay_waits_total`, `icecore_commit_delay_waits_out_total`.
    pub waits: AtomicU64,
    pub waits_out: AtomicU64,
    pub bytes: AtomicU64,
    pub syncs: AtomicU64,
    pub segments: AtomicU64,
    /// Spare segments written with zeros, not reserved by `fallocate`
    /// (`icecore_spares_zeroed_total`).
    pub spares_zeroed: AtomicU64,
    pub recovery_scanned_bytes: AtomicU64,
    /// Bytes of records in the log now (what the node cap bounds).
    pub log_bytes: AtomicU64,
    /// The newest append time given (ms): no record is stamped before it.
    pub newest_ms: AtomicU64,
    /// Each group commit's write and fsync, and the bytes it made durable.
    pub commits: Commits,
    synced_bytes: AtomicU64,
    /// Groups written to the log (a write each), on a caller or the WAL thread.
    pub groups: AtomicU64,
}

#[derive(Debug)]
pub struct Commits {
    pub seconds: Histogram,
    pub bytes: Histogram,
}

impl Default for Commits {
    fn default() -> Commits {
        Commits {
            seconds: Histogram::new(crate::metrics::SECONDS),
            bytes: Histogram::new(crate::metrics::BYTES),
        }
    }
}

type Done = oneshot::Sender<Result<Lsn, String>>;

/// The batches submitted in hold scopes, in submit order, with their answers (`Wal::hold`).
type Stash = Vec<(Batch, bool, Done)>;

enum Req {
    Append {
        batch: Batch,
        /// It replaces a conflicting batch under its identity (`encode_replacing_key`).
        replaces: bool,
        done: Done,
    },
    /// The cleaner's steps, on this thread between groups.
    Retain { job: Job, done: Done },
    /// Write caching: the flush deadline moved (`Log::flush_due`).
    Wake,
}

enum Job {
    /// Records copied forward as they are (one group), synced as appends are.
    Copy(Vec<(Meta, bytes::Bytes)>),
    /// `Log::begin_drop`: syncs what is unsynced (the copies), writes the manifest, and hands
    /// back the dropped files to remove or recycle off the WAL thread.
    Drop(
        Lsn,
        bool,
        oneshot::Sender<Result<(Lsn, icecore_storage::DropFiles), String>>,
    ),
    /// Write caching: syncs what is unsynced now (before a checkpoint covers it).
    Sync,
    /// `Log::seal_active`: the active segment is sealed before it is full.
    Seal,
    /// `Log::scrub`, sealing or not.
    Scrub(bool),
}

tokio::task_local! {
    /// Set while a task polls a frame's first poll under `Wal::held` (`Wal::is_held`).
    static HELD: ();
}

#[derive(Clone)]
pub struct Wal {
    tx: mpsc::Sender<Req>,
    log: Arc<Mutex<icecore_storage::Log>>,
    /// Write caching: set while the WAL thread runs a slow step (a roll, retention), during which
    /// callers queue their batches to it instead of waiting for the log. Taken before `log`.
    gate: Arc<Mutex<bool>>,
    /// Write caching: the hold scopes open (`Wal::hold`) and the batches submitted in them, in
    /// submit order, with their answers. Taken after `gate`, before `log`.
    hold: Arc<Mutex<(u32, Stash)>>,
    caching: bool,
    pub stats: Arc<WalStats>,
    pub fatal: Arc<AtomicBool>,
    pub reader: Reader,
    /// What one group, and so one batch, may take of a segment.
    room: usize,
    /// Under `sim`: the log closed when the last handle drops, as at a simulated host's crash,
    /// there and then. Else the WAL thread would write what was queued to it on the machine's
    /// timing, among the restarted node's steps, and a seed would not replay.
    #[cfg(feature = "sim")]
    _closes: Arc<Closes>,
}

/// `Wal::hold`'s scope.
pub struct Hold<'a>(&'a Wal);

impl Drop for Hold<'_> {
    fn drop(&mut self) {
        self.0.release();
    }
}

#[cfg(feature = "sim")]
struct Closes(Arc<Mutex<icecore_storage::Log>>);

#[cfg(feature = "sim")]
impl Drop for Closes {
    fn drop(&mut self) {
        self.0.lock().close();
    }
}

use crate::store::now_ms;

/// The append time for a new record: now, but never before one already given (the wall clock
/// can step back), so a stream's trim order (`store::Age`) is the log's order for new records.
fn stamp(stats: &WalStats) -> u64 {
    let t = now_ms();
    stats.newest_ms.fetch_max(t, Ordering::Relaxed).max(t)
}

impl Wal {
    /// Opens (and recovers) the segment log and starts the writer thread, with no commit
    /// delay.
    pub fn open(cfg: Config) -> Result<Wal> {
        Self::open_with(cfg, Delay::default())
    }

    /// `open`, its group commits under `delay`.
    pub fn open_with(cfg: Config, delay: Delay) -> Result<Wal> {
        let caching = cfg.flush_delay_ms > 0;
        let room = (cfg.segment_size.saturating_sub(icecore_storage::SEG_HEADER)) as usize;
        let room = room.min(MAX_GROUP_BYTES);
        let log = icecore_storage::Log::open(cfg)?;
        let reader = log.reader();
        let (tx, rx) = mpsc::channel::<Req>();
        let stats = Arc::new(WalStats::default());
        let s = log.stats();
        stats.segments.store(s.segments as u64, Ordering::Relaxed);
        stats.log_bytes.store(s.log_bytes, Ordering::Relaxed);
        // (the open's own syncs are no group commit)
        stats.syncs.store(s.syncs, Ordering::Relaxed);
        stats.synced_bytes.store(s.synced_bytes, Ordering::Relaxed);
        stats.newest_ms.store(log.max_time(), Ordering::Relaxed);
        stats
            .recovery_scanned_bytes
            .store(s.recovery_scanned_bytes, Ordering::Relaxed);
        let fatal = Arc::new(AtomicBool::new(false));
        let log = Arc::new(Mutex::new(log));
        let gate = Arc::new(Mutex::new(false));
        {
            let log = log.clone();
            let gate = gate.clone();
            let stats = stats.clone();
            let fatal = fatal.clone();
            let w = move || writer(log, gate, rx, stats, fatal, room, delay);
            let w = icecore_storage::log::on_this_disk(w);
            thread::Builder::new().name("icecore-wal".into()).spawn(w)?;
        }
        Ok(Wal {
            tx,
            #[cfg(feature = "sim")]
            _closes: Arc::new(Closes(log.clone())),
            log,
            gate,
            hold: Arc::new(Mutex::new((0, vec![]))),
            caching,
            stats,
            fatal,
            reader,
            room,
        })
    }

    /// Closes the log (`icecore_storage::Log::close`) once the write under way is done: every
    /// later append fails, and the directory is free for the next open, whoever still holds
    /// this WAL.
    pub fn close(&self) {
        self.log.lock().close();
    }

    /// Whether a segment of this log holds `batch`, as a replacement too (its key is the
    /// longer one): one that does not is refused before any side effect, where the log would
    /// refuse it once it is queued (with its dedup ids claimed: the node fences).
    pub fn fits(&self, batch: &Batch) -> bool {
        cost(batch) <= self.room
    }

    /// Resolves with the batch's LSN once it is on stable storage.
    pub async fn append(&self, batch: Batch) -> Result<Lsn> {
        Self::durable(self.submit(batch)?).await
    }

    /// Queues the batch (under write caching: writes it on the caller): a tenant's batches
    /// reach the log in the order they are submitted (so a writer log's do); two tenants'
    /// take byte-fair turns (`Fair`), and one submitted later may be logged first.
    pub fn submit(&self, batch: Batch) -> Result<oneshot::Receiver<Result<Lsn, String>>> {
        self.submit_as(batch, false)
    }

    /// Logs `batch` in place of the conflicting batch this node holds under its identity.
    pub async fn append_replacing(&self, batch: Batch) -> Result<Lsn> {
        Self::durable(self.submit_as(batch, true)?).await
    }

    fn submit_as(
        &self,
        batch: Batch,
        replaces: bool,
    ) -> Result<oneshot::Receiver<Result<Lsn, String>>> {
        if self.fatal.load(Ordering::Acquire) {
            bail!("storage is fenced after a fatal error");
        }
        let (done, rx) = oneshot::channel();
        // (its identity, the record's tag, taken before the gate and the log's lock: a batch's
        // own is a hash of its whole body, asked for once, `Batch::ident`)
        batch.ident();
        // held until the batch is written or queued: no batch submitted after it goes first
        let mut gate = self.caching.then(|| self.gate.lock());
        // a hold scope open: the batch joins its stash, whatever the gate (the WalGate model's
        // `join_stash`: queued or written now it would go before the stash's earlier batches)
        if let Some(g) = &mut gate {
            let mut h = self.hold.lock();
            if h.0 > 0 {
                // (one group takes at most `room`: past it the stash goes first, then this one
                // waits in a new one)
                let held: usize = h.1.iter().map(|(b, ..)| cost(b)).sum();
                if held + cost(&batch) > self.room {
                    let stash = std::mem::take(&mut h.1);
                    drop(h);
                    self.drain(g, stash);
                    h = self.hold.lock();
                }
                h.1.push((batch, replaces, done));
                return Ok(rx);
            }
        }
        if let Some(g) = &mut gate
            && !**g
        {
            let log = self.log.lock();
            let item = [(
                meta(&batch, replaces, stamp(&self.stats)),
                batch.bytes.clone(),
            )];
            // (a slow step, a roll or a sync, goes to the thread: the WalGate model's `Rolls`)
            if !log.rolls(&item) && !log.would_sync(&item) {
                drop(gate);
                let _ = done.send(self.write(log, &item));
                return Ok(rx);
            }
            **g = true; // the WAL thread rolls or syncs; the batches after this one queue behind it
        }
        self.tx
            .send(Req::Append {
                batch,
                replaces,
                done,
            })
            .map_err(|_| anyhow::anyhow!("wal writer stopped"))?;
        Ok(rx)
    }

    /// Write caching: a hold scope. While one is open every batch submitted waits in its stash
    /// (at most what one group takes, `room`); when a scope ends the stash is written as one
    /// group, a write and the log's lock for a
    /// node's whole frame of batches (`held`), each with its own LSN. With the gate up (the WAL
    /// thread rolls or runs a step), or a stash that rolls, it goes to the thread instead,
    /// behind what is queued there, so the caller never waits for a slow step (the WalGate
    /// model's `queue_if_gated`). Nothing without write caching: the thread groups batches.
    pub fn hold(&self) -> Hold<'_> {
        if self.caching {
            let _g = self.gate.lock();
            self.hold.lock().0 += 1;
        }
        Hold(self)
    }

    /// Whether the calling task is in `Wal::held`'s first poll (a frame's batches submitting
    /// as one group): its own, not another task's (`Node::replicate_to` coalesces the frame's
    /// replicates then).
    pub fn is_held(&self) -> bool {
        HELD.try_with(|_| ()).is_ok()
    }

    /// `f`'s first poll under a hold scope: the batches it submits then are one group, and the
    /// rest of `f` runs without one (a frame of appends or replicates: each submits before its
    /// first wait).
    pub async fn held<F: std::future::Future>(&self, f: F) -> F::Output {
        let mut f = std::pin::pin!(f);
        let first = {
            let _h = self.hold();
            std::future::poll_fn(|cx| {
                std::task::Poll::Ready(HELD.sync_scope((), || f.as_mut().poll(cx)))
            })
            .await
        };
        match first {
            std::task::Poll::Ready(v) => v,
            std::task::Poll::Pending => f.await,
        }
    }

    /// The end of a hold scope (`Hold::drop`): what is held so far is written (or queued),
    /// whether other scopes are open or not; what they submit after waits for their ends.
    fn release(&self) {
        if !self.caching {
            return;
        }
        let mut gate = self.gate.lock();
        let stash = {
            let mut h = self.hold.lock();
            h.0 -= 1;
            std::mem::take(&mut h.1)
        };
        self.drain(&mut gate, stash);
    }

    /// Writes a stash as one group under the log's lock, or with the gate up (`gated`), or a
    /// stash that rolls, queues it to the thread, behind what waits there. Called with the
    /// gate's mutex held: nothing submitted after goes first.
    fn drain(&self, gated: &mut bool, stash: Stash) {
        if stash.is_empty() {
            return;
        }
        // (the thread outlives every sender: were it gone, `done` dropped is the waiter's error)
        let queue = |stash: Stash| {
            for (batch, replaces, done) in stash {
                let _ = self.tx.send(Req::Append {
                    batch,
                    replaces,
                    done,
                });
            }
        };
        if *gated {
            return queue(stash);
        }
        let log = self.log.lock();
        let t = stamp(&self.stats);
        let items: Vec<(Meta, bytes::Bytes)> = (stash.iter())
            .map(|(b, replaces, _)| (meta(b, *replaces, t), b.bytes.clone()))
            .collect();
        if log.rolls(&items) || log.would_sync(&items) {
            drop(log);
            *gated = true; // the WAL thread rolls or syncs; what comes after queues behind the stash
            return queue(stash);
        }
        match self.write(log, &items) {
            Ok(first) => {
                for (i, (.., done)) in stash.into_iter().enumerate() {
                    let _ = done.send(Ok(first + i as u64));
                }
            }
            Err(e) => {
                for (.., done) in stash {
                    let _ = done.send(Err(e.clone()));
                }
            }
        }
    }

    /// Write caching: appends a batch that neither rolls nor crosses twice `flush_bytes` on the
    /// calling thread, and wakes the WAL thread only when the flush deadline moves (the first
    /// unsynced write, or `flush_bytes` crossed).
    fn write(
        &self,
        mut log: MutexGuard<'_, icecore_storage::Log>,
        item: &[(Meta, bytes::Bytes)],
    ) -> Result<Lsn, String> {
        let due = log.flush_due();
        let t = crate::clock::now();
        let r = log.append_bytes(item);
        publish(&log, &self.stats, &self.fatal, crate::clock::elapsed(t));
        let wake = log.flush_due() != due;
        drop(log);
        if wake {
            let _ = self.tx.send(Req::Wake);
        }
        r.map_err(|e| {
            tracing::error!("storage append failed: {e}");
            e.to_string()
        })
    }

    /// Waits for a submitted batch's LSN.
    pub async fn durable(rx: oneshot::Receiver<Result<Lsn, String>>) -> Result<Lsn> {
        Self::recv(rx).await
    }

    async fn recv<T>(rx: oneshot::Receiver<Result<T, String>>) -> Result<T> {
        // The simulation's build (`sim`, crates/cluster/tests/sim.rs) gives the disk no
        // timing: the WAL thread's answer is waited for here, on the host's thread, in no
        // virtual time (a write and its sync land in one step). Else when it lands among the
        // simulation's steps is the machine's timing, and a seed would not replay
        // (spec/README.md, "Not simulated yet").
        #[cfg(feature = "sim")]
        let r = {
            let mut rx = rx;
            loop {
                match rx.try_recv() {
                    Err(oneshot::error::TryRecvError::Empty) => std::thread::yield_now(),
                    r => break r.map_err(drop),
                }
            }
        };
        #[cfg(not(feature = "sim"))]
        let r = rx.await.map_err(drop);
        match r {
            Ok(Ok(v)) => Ok(v),
            Ok(Err(e)) => bail!("storage: {e}"),
            Err(_) => bail!("wal writer dropped request"),
        }
    }

    /// The sealed segments, oldest first, how many of them these bounds drop (`max_age_ms`
    /// before now), and the log's bytes.
    pub fn retirable(
        &self,
        max_bytes: Option<u64>,
        max_age_ms: Option<u64>,
    ) -> (Vec<Sealed>, usize, u64) {
        let cutoff = max_age_ms.map(|a| now_ms().saturating_sub(a));
        let log = self.log.lock();
        let (segs, total) = log.segments();
        (segs, log.retirable(max_bytes, cutoff), total)
    }

    /// Logs `records` again, unchanged, as one group; resolves with the first one's new LSN.
    pub async fn copy(&self, records: Vec<(Meta, bytes::Bytes)>) -> Result<Lsn> {
        self.request(Job::Copy(records)).await
    }

    /// Makes everything written durable, then drops the sealed segments that end at or below
    /// `end`; returns the new first LSN.
    pub async fn drop_until(&self, end: Lsn) -> Result<Lsn> {
        self.drop_with(end, true).await
    }

    /// `drop_until`, the files removed: none is a spare that keeps their bytes (a delete's).
    pub async fn drop_removing(&self, end: Lsn) -> Result<Lsn> {
        self.drop_with(end, false).await
    }

    async fn drop_with(&self, end: Lsn, recycle: bool) -> Result<Lsn> {
        let (tx, rx) = oneshot::channel();
        let (done, _) = oneshot::channel();
        self.tx
            .send(Req::Retain {
                job: Job::Drop(end, recycle, tx),
                done,
            })
            .map_err(|_| anyhow::anyhow!("wal writer stopped"))?;
        let (floor, files) = Self::recv(rx).await?;
        let failed = crate::node::blocking(move || files.finish())
            .await?
            .map_err(|e| anyhow::anyhow!("storage: {e}"))?;
        say_unremoved(0, failed);
        Ok(floor)
    }

    /// Seals the active segment now, if it holds a record and a spare segment is ready, so
    /// that its batches can leave RAM (`Log::seal_active`). A roll, on the WAL thread as
    /// every roll is.
    pub async fn seal(&self) -> Result<Lsn> {
        self.request(Job::Seal).await
    }

    /// Scrubs the spares, the active segment's tail and the sealed segments' slack
    /// (`Log::scrub`), and with `seal` seals the active segment: one job, on the WAL thread as
    /// every roll is.
    pub async fn scrub(&self, seal: bool) -> Result<()> {
        self.request(Job::Scrub(seal)).await.map(|_| ())
    }

    /// The bytes of records in the active segment.
    pub fn active_bytes(&self) -> u64 {
        self.log.lock().active_bytes()
    }

    /// Whether a seal now would find its next segment ready (an early seal waits for one).
    #[cfg(any(test, feature = "test-util"))]
    pub fn spare_ready(&self) -> bool {
        self.log.lock().spare_ready()
    }

    /// `seal` once a spare is ready, which a seal needs: a spare is made in the background,
    /// and a test that seals before it is ready seals nothing (a loaded runner's disk took
    /// over 5 s). Waited for without a bound.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn seal_when_ready(&self) -> Result<Lsn> {
        while !self.spare_ready() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        self.seal().await
    }

    /// Makes everything written so far durable (a no-op without write caching).
    pub async fn sync(&self) -> Result<Lsn> {
        self.request(Job::Sync).await
    }

    async fn request(&self, job: Job) -> Result<Lsn> {
        let (done, rx) = oneshot::channel();
        self.tx
            .send(Req::Retain { job, done })
            .map_err(|_| anyhow::anyhow!("wal writer stopped"))?;
        Self::durable(rx).await
    }
}

/// What a batch takes of its group's segment: its record, with a key no shorter than its own
/// (`encode_replacing_key`).
fn cost(b: &Batch) -> usize {
    let key = 13 + b.id.log.stream.len() + b.id.log.writer.len();
    icecore_storage::record::encoded_len(key, b.bytes.len())
}

fn meta(b: &Batch, replaces: bool, time_ms: u64) -> Meta {
    Meta {
        key: if replaces {
            encode_replacing_key(&b.id.log)
        } else {
            encode_log_key(&b.id.log)
        },
        first_seq: b.id.first_seq,
        count: b.count,
        tag: b.ident(),
        time_ms,
        // (when it was accepted, carried with it: this group's time, where it was accepted here)
        accept_ms: b.accept_ms.unwrap_or(time_ms),
    }
}

/// Publishes the log's stats; `took`: how long the step that ran just now took, an fsync's
/// time if it synced.
fn publish(
    log: &icecore_storage::Log,
    stats: &WalStats,
    fatal: &AtomicBool,
    took: std::time::Duration,
) {
    // a fatal error fences the log for good; the node stops acknowledging until restart. Only
    // ever raise it: the node also fences on its own (a claimed batch that failed to store).
    if log.is_fenced() {
        fatal.store(true, Ordering::Release);
    }
    stats.groups.fetch_add(1, Ordering::Relaxed);
    let s = log.stats();
    if stats.syncs.swap(s.syncs, Ordering::Relaxed) < s.syncs {
        let synced = s.synced_bytes - stats.synced_bytes.swap(s.synced_bytes, Ordering::Relaxed);
        stats.commits.seconds.observe(took.as_nanos() as u64);
        stats.commits.bytes.observe(synced);
    }
    stats.bytes.store(s.bytes, Ordering::Relaxed);
    stats.segments.store(s.segments as u64, Ordering::Relaxed);
    stats.log_bytes.store(s.log_bytes, Ordering::Relaxed);
    stats
        .spares_zeroed
        .store(s.spares_zeroed, Ordering::Relaxed);
}

/// Says, in the log only, that a drop left files it did not remove (`Stats::removes_failed`
/// went from `before` to `now`): the next open removes them.
fn say_unremoved(before: u64, now: u64) {
    let n = now.saturating_sub(before);
    if n > 0 {
        tracing::warn!(
            "retention: {n} dropped segment files were not removed; the next open removes them"
        );
    }
}

/// A slow retention step: raises the gate (callers queue meanwhile rather than wait for the
/// log) and runs `f` under the log's lock, unless the storage is fenced: a copy, drop, seal or
/// scrub queued before the fence was set runs no more than an append does (`submit_as`).
fn slow(
    gate: &Mutex<bool>,
    log: &Mutex<icecore_storage::Log>,
    stats: &WalStats,
    fatal: &AtomicBool,
    f: &mut dyn FnMut(&mut icecore_storage::Log) -> icecore_storage::Result<Lsn>,
) -> icecore_storage::Result<Lsn> {
    *gate.lock() = true;
    #[cfg(any(test, feature = "test-util"))]
    drop(stats.step.lock());
    let mut log = log.lock();
    if fatal.load(Ordering::Acquire) {
        return Err(icecore_storage::Error::Fatal("storage is fenced".into()));
    }
    let t = crate::clock::now();
    let r = f(&mut log);
    publish(&log, stats, fatal, crate::clock::elapsed(t));
    r
}

/// Runs the due deferred fsync without holding the log, so writers go on meanwhile.
fn flush(log: &Mutex<icecore_storage::Log>, stats: &WalStats, fatal: &AtomicBool) {
    if let Err(e) = flush_res(log, stats, fatal) {
        tracing::error!("storage flush failed: {e}");
    }
}

fn flush_res(
    log: &Mutex<icecore_storage::Log>,
    stats: &WalStats,
    fatal: &AtomicBool,
) -> icecore_storage::Result<Lsn> {
    // (the LSN as the fsync is taken out: a batch written while it runs is not covered)
    let (f, lsn) = {
        let mut l = log.lock();
        (l.begin_flush()?, l.next_lsn())
    };
    match f {
        Some(f) => {
            let t = crate::clock::now();
            let r = f.sync();
            let took = crate::clock::elapsed(t);
            let mut l = log.lock();
            let r = l.end_flush(f, r);
            publish(&l, stats, fatal, took);
            r.map(|()| lsn)
        }
        None => Ok(lsn),
    }
}

/// The commit delay (`NodeConfig::commit_delay_us`, PostgreSQL's `commit_delay` and
/// `commit_siblings`): once a group commit held at least `siblings` batches, the next waits up
/// to `wait` (and no longer than that group's write and fsync took) before its own, until as
/// many have queued, so they share its fsync. None (the default): no wait. Acks still follow
/// the group's fsync.
#[derive(Clone, Copy, Debug, Default)]
pub struct Delay {
    pub wait: std::time::Duration,
    pub siblings: usize,
}

impl Delay {
    /// How long to wait for more batches after a group of `group` whose write and fsync took
    /// `took`: none after a group smaller than `siblings` (a writer alone, or few), else `wait`
    /// but no longer than the fsync before (a disk whose flushes are cheap waits little). None
    /// for no wait at all (shuttle's `recv_timeout` never times out).
    fn after(self, group: usize, took: std::time::Duration) -> Option<std::time::Duration> {
        let wait = self.wait.min(took);
        (group >= self.siblings && !wait.is_zero()).then_some(wait)
    }
}

fn writer(
    log: Arc<Mutex<icecore_storage::Log>>,
    gate: Arc<Mutex<bool>>,
    rx: mpsc::Receiver<Req>,
    stats: Arc<WalStats>,
    fatal: Arc<AtomicBool>,
    room: usize,
    delay: Delay,
) {
    // the batches of the group before (`Delay::siblings`), and how long its write and fsync took
    let (mut last_group, mut last_took) = (0, std::time::Duration::ZERO);
    // (each batch with the order it came in: a retention step runs once those before it are
    // logged, `owed`)
    let mut queued: Fair<(Batch, bool, Done, u64)> = Fair::new();
    let mut came = 0u64;
    // a retention step, waiting for the batches queued before it: those that came before
    // `.2`, of which `.3` are still queued
    let mut job: Option<(Job, Done, u64, usize)> = None;
    // a second step, which waits in the channel's place until the first has run
    let mut later: Option<Req> = None;
    let mut take_in = |r: Req, queued: &mut Fair<_>, job: &mut Option<_>| match r {
        Req::Append {
            batch,
            replaces,
            done,
        } => {
            came += 1;
            let item = (batch, replaces, done, came);
            queued.push(cost(&item.0), item, |(b, ..)| tenant(&b.id.log.stream))
        }
        Req::Retain { job: j, done } => *job = Some((j, done, came + 1, queued.len)),
        Req::Wake => {}
    };
    loop {
        if queued.is_empty() && job.is_none() {
            let first = {
                // the slow step that diverted callers is over once nothing is queued behind it:
                // nothing in the channel, and (the WalGate model, `ClearHeld`) nothing held here
                let mut g = gate.lock();
                let first = if *g { rx.try_recv().ok() } else { None };
                *g &= first.is_some();
                first
            };
            let first = match first {
                Some(r) => r,
                None => {
                    #[cfg(any(test, feature = "test-util"))]
                    std::thread::sleep(std::time::Duration::from_millis(
                        stats.park_delay_ms.load(Ordering::Relaxed),
                    ));
                    let due = log.lock().flush_due();
                    let next = match due {
                        None => rx.recv().map_err(|_| true),
                        Some(due) => rx
                            .recv_timeout(due.saturating_duration_since(crate::clock::now()))
                            .map_err(|e| e == mpsc::RecvTimeoutError::Disconnected),
                    };
                    match next {
                        Ok(r) => r,
                        Err(true) => {
                            let _ = log.lock().flush();
                            return;
                        }
                        Err(false) => {
                            flush(&log, &stats, &fatal);
                            continue;
                        }
                    }
                }
            };
            take_in(first, &mut queued, &mut job);
        }
        // the commit delay (`Delay::after`): under a queue, wait for as many batches as the
        // group before held to join this one before its write and fsync, so a disk whose
        // flushes are the bottleneck takes fewer, larger ones; the wait ends once they have
        // come (`the_commit_delay_ends_once_as_many_as_the_group_before_have_come`), and every
        // ack still follows its group's fsync.
        let until = (delay.after(last_group, last_took)).map(|w| crate::clock::now() + w);
        stats
            .waits
            .fetch_add(until.is_some() as u64, Ordering::Relaxed);
        // whatever else is queued joins its tenant's queue, past a retention step too (a batch
        // that came after it takes its turns meanwhile, `a_tenant_s_batch_is_not_logged_behind_
        // another_tenant_s_backlog_and_a_step`): the step runs once the batches that came before
        // it are logged. A second step waits for the first, and stops the intake till then.
        while later.is_none() {
            let r = match until {
                Some(u) if queued.len < last_group => {
                    let r = rx.recv_timeout(u.saturating_duration_since(crate::clock::now()));
                    stats
                        .waits_out
                        .fetch_add(r.is_err() as u64, Ordering::Relaxed);
                    r
                }
                _ => rx.try_recv().map_err(|_| mpsc::RecvTimeoutError::Timeout),
            };
            let Ok(r) = r else { break };
            match r {
                Req::Retain { .. } if job.is_some() => later = Some(r),
                r => take_in(r, &mut queued, &mut job),
            }
        }
        if job.as_ref().is_some_and(|j| j.3 == 0) {
            let Some((step, done, ..)) = job.take() else {
                continue;
            };
            let gated = |f| slow(&gate, &log, &stats, &fatal, f);
            let r = match step {
                Job::Sync => flush_res(&log, &stats, &fatal),
                Job::Copy(records) => gated(&mut |l| l.append_bytes(&records)),
                // (its answer is `reply`, with the files `Wal::drop_with` removes or recycles off
                // this thread; `done` is no one's)
                Job::Drop(end, recycle, reply) => {
                    let mut r = None;
                    let ran = gated(&mut |l| {
                        r = Some(l.begin_drop(end, recycle));
                        Ok(0)
                    });
                    // (not run: the storage is fenced)
                    let r = r.unwrap_or_else(|| Err(ran.expect_err("refused")));
                    let _ = reply.send(r.map_err(|e| e.to_string()));
                    Ok(0)
                }
                // (with no spare ready the roll would zero-fill a segment here, with every append
                // behind it: the early seal waits for the next relief instead)
                Job::Seal => gated(&mut |l| match l.spare_ready() {
                    true => l.seal_active().map(|_| l.next_lsn()),
                    false => Ok(l.next_lsn()),
                }),
                Job::Scrub(seal) => gated(&mut |l| l.scrub(seal).map(|()| l.next_lsn())),
            };
            let _ = done.send(r.map_err(|e| e.to_string()));
            if let Some(r) = later.take() {
                take_in(r, &mut queued, &mut job);
            }
            continue;
        }
        if queued.is_empty() {
            continue;
        }
        // a group is one write into one segment: what is queued beyond a segment's room
        // waits for the next group (the log refuses a group that does not fit, all of it)
        #[cfg(any(test, feature = "test-util"))]
        drop(stats.commit.lock());
        #[cfg(any(test, feature = "test-util"))]
        crate::panics::fault("wal");
        let mut group = queued.take(room);
        last_group = group.len();
        if let Some((.., before, owed)) = job.as_mut() {
            *owed -= group.iter().filter(|x| x.3 < *before).count();
        }
        let t = stamp(&stats);
        let items: Vec<(Meta, bytes::Bytes)> = group
            .iter()
            .map(|(b, replaces, ..)| (meta(b, *replaces, t), b.bytes.clone()))
            .collect();
        let r = {
            let mut log = log.lock();
            let t = crate::clock::now();
            let r = log.append_bytes(&items);
            last_took = crate::clock::elapsed(t);
            publish(&log, &stats, &fatal, last_took);
            r
        };
        match r {
            Ok(first) => {
                for (i, (_, _, done, _)) in group.drain(..).enumerate() {
                    let _ = done.send(Ok(first + i as u64));
                }
            }
            Err(e) => {
                tracing::error!("storage append failed: {e}");
                let msg = e.to_string();
                for (_, _, done, _) in group.drain(..) {
                    let _ = done.send(Err(msg.clone()));
                }
            }
        }
    }
}

/// A frame's batches under write caching, held and written as one group (the WalGate model's
/// hold scope, crates/models/src/wal.rs: `join_stash`, `queue_if_gated`).
#[cfg(test)]
mod model_hold {
    use super::*;
    use crate::proto::LogId;

    fn at(seq: u64, len: usize) -> Batch {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::parse(Batch::encode(&log, seq, &[(1, &vec![7u8; len][..])]).unwrap());
        b.unwrap()
    }

    fn caching(dir: &std::path::Path, segment: u64) -> Wal {
        let mut c = Config::new(dir);
        (c.segment_size, c.flush_delay_ms, c.flush_bytes) = (segment, 60_000, 1 << 30);
        Wal::open(c).unwrap()
    }

    /// Why: a node's frame of single-event batches was a write each under write caching, a
    /// pwrite and the log's lock a batch: 17-19% of a replica's CPU at one record a batch. Held,
    /// the frame's batches are one group, in the order submitted, each its own LSN.
    #[tokio::test]
    async fn a_frame_held_is_written_as_one_group_in_submit_order() {
        let dir = tempfile::tempdir().unwrap();
        let wal = caching(dir.path(), 64 << 20);
        let before = wal.stats.groups.load(Ordering::Relaxed);
        let rxs: Vec<_> = {
            let _h = wal.hold();
            (0..8)
                .map(|seq| wal.submit(at(seq, 100)).unwrap())
                .collect()
        };
        for (seq, rx) in rxs.into_iter().enumerate() {
            assert_eq!(
                Wal::durable(rx).await.unwrap(),
                seq as u64,
                "in submit order"
            );
        }
        assert_eq!(
            wal.stats.groups.load(Ordering::Relaxed) - before,
            1,
            "one write"
        );
    }

    /// Why (`queue_if_gated`, `join_stash`): with the gate up (the WAL thread rolls) the held
    /// batches go to the thread behind what is queued, and a batch submitted after them, gate up
    /// or not, behind them: written in submit order, the caller never waiting for the roll.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_frame_held_across_a_roll_keeps_submit_order() {
        let dir = tempfile::tempdir().unwrap();
        let wal = caching(dir.path(), 1 << 20);
        let mut rxs = vec![];
        for seq in 0..40 {
            // (the rolls, every tenth, fall on held batches)
            let h = (seq % 5 != 2).then(|| wal.hold());
            rxs.push(wal.submit(at(seq, 100 << 10)).unwrap());
            drop(h);
        }
        for (seq, rx) in rxs.into_iter().enumerate() {
            assert_eq!(
                Wal::durable(rx).await.unwrap(),
                seq as u64,
                "in submit order"
            );
        }
        assert!(
            wal.stats.segments.load(Ordering::Relaxed) > 1,
            "never rolled"
        );
    }

    /// Why: holds overlap (frames on two workers at once). Written only once the last ended,
    /// a stash grew and its acks waited for as long as the scopes kept overlapping: each end
    /// writes what is held so far, and what comes after waits for the next.
    #[tokio::test]
    async fn each_hold_s_end_writes_what_is_held_so_far() {
        let dir = tempfile::tempdir().unwrap();
        let wal = caching(dir.path(), 64 << 20);
        let before = wal.stats.groups.load(Ordering::Relaxed);
        let outer = wal.hold();
        let a = wal.submit(at(0, 100)).unwrap();
        let inner = wal.hold();
        let b = wal.submit(at(1, 100)).unwrap();
        drop(inner);
        assert_eq!(
            wal.stats.groups.load(Ordering::Relaxed) - before,
            1,
            "written"
        );
        let c = wal.submit(at(2, 100)).unwrap();
        drop(outer);
        let lsns = [a, b, c].map(|rx| futures::executor::block_on(Wal::durable(rx)).unwrap());
        assert_eq!(lsns, [0, 1, 2]);
        assert_eq!(wal.stats.groups.load(Ordering::Relaxed) - before, 2);
    }

    /// Why: once every scope ended a batch is written as it comes: a scope's end that left the
    /// count of open scopes up stashed every later batch, never written and never acked.
    #[tokio::test]
    async fn after_the_last_hold_ends_a_batch_is_written_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let wal = caching(dir.path(), 64 << 20);
        drop((wal.hold(), wal.hold()));
        let before = wal.stats.groups.load(Ordering::Relaxed);
        let rx = wal.submit(at(0, 100)).unwrap();
        assert_eq!(wal.stats.groups.load(Ordering::Relaxed) - before, 1);
        Wal::durable(rx).await.unwrap();
    }

    /// Why: a scope that held nothing writes nothing (a frame of reads, or of batches all
    /// refused before the log), and a stash the log refuses fails each of its batches, never
    /// acks one.
    #[tokio::test]
    async fn an_empty_hold_writes_nothing_and_a_refused_stash_fails_each_batch() {
        let dir = tempfile::tempdir().unwrap();
        let wal = caching(dir.path(), 64 << 20);
        let before = wal.stats.groups.load(Ordering::Relaxed);
        drop(wal.hold());
        assert_eq!(wal.stats.groups.load(Ordering::Relaxed), before);
        wal.close();
        let rxs: Vec<_> = {
            let _h = wal.hold();
            (0..2)
                .map(|seq| wal.submit(at(seq, 100)).unwrap())
                .collect()
        };
        for rx in rxs {
            assert!(Wal::durable(rx).await.is_err());
        }
    }

    /// Why: one group must fit what the log takes at once (`room`): a stash past it, frames of
    /// several peers held together, was refused whole by the log, every batch of it failed (a
    /// claimed one fences the node). A batch that would take the stash past it writes the stash
    /// first.
    #[tokio::test]
    async fn a_stash_never_grows_past_what_one_group_may_take() {
        let dir = tempfile::tempdir().unwrap();
        let wal = caching(dir.path(), 256 << 20);
        let n = 3 * wal.room / (1 << 20) + 1;
        let rxs: Vec<_> = {
            let _h = wal.hold();
            (0..n as u64)
                .map(|seq| wal.submit(at(seq, 1 << 20)).unwrap())
                .collect()
        };
        for (seq, rx) in rxs.into_iter().enumerate() {
            assert_eq!(
                Wal::durable(rx).await.unwrap(),
                seq as u64,
                "stored, in submit order"
            );
        }
    }

    /// Why: a stash that fills `room` exactly is one group the log takes: written early, its
    /// batches cost a write more each time the frames' sizes add up to a segment.
    #[tokio::test]
    async fn a_stash_that_fills_one_group_exactly_is_one_write() {
        let dir = tempfile::tempdir().unwrap();
        let wal = caching(dir.path(), 1 << 20);
        let a = at(0, wal.room / 2);
        let len = (1..4096)
            .map(|d| wal.room / 2 - d)
            .find(|&len| cost(&a) + cost(&at(1, len)) == wal.room)
            .expect("a size that fills the group");
        let before = wal.stats.groups.load(Ordering::Relaxed);
        let rxs = {
            let _h = wal.hold();
            [wal.submit(a).unwrap(), wal.submit(at(1, len)).unwrap()]
        };
        for rx in rxs {
            Wal::durable(rx).await.unwrap();
        }
        assert_eq!(wal.stats.groups.load(Ordering::Relaxed) - before, 1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{LogId, decode_record_key};

    /// Why: a batch `submit` takes is one its caller has admitted (`inflight_bytes` holds its
    /// bytes until the ack, docs/MEMORY.md) and may have claimed dedup ids for: refused here, the
    /// node fences (`begin_local`). However long the disk stalls, every batch queues and commits,
    /// in order; the queue's bound is `inflight_bytes`, in bytes, not a count here.
    #[tokio::test]
    async fn a_stalled_disk_queues_every_admitted_batch() {
        let dir = tempfile::tempdir().unwrap();
        let sync = Arc::new(std::sync::Mutex::new(()));
        let mut c = Config::new(dir.path());
        c.failpoints.hold_data_sync = Some(sync.clone());
        let wal = Wal::open(c).unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let held = sync.lock().unwrap();
        let rxs: Vec<_> = (0..70_000)
            .map(|seq| {
                let b = Batch::parse(Batch::encode(&log, seq, &[(1, b"e")]).unwrap()).unwrap();
                wal.submit(b).unwrap()
            })
            .collect();
        drop(held);
        let mut last = None;
        for rx in rxs {
            let lsn = Wal::durable(rx).await.unwrap();
            assert!(last < Some(lsn), "in submit order");
            last = Some(lsn);
        }
    }

    #[tokio::test]
    async fn only_a_replacement_is_logged_with_a_replacing_key() {
        // through the WAL thread (fsync per ack) and on the caller (write caching)
        for flush_delay_ms in [0, 100] {
            replacing_key(flush_delay_ms).await;
        }
    }

    #[tokio::test]
    async fn append_times_never_go_back_when_the_clock_does() {
        // Why: a stream trims oldest first by append time (`store::Age`) and forgets everything below
        // the last batch it trimmed in that order. A batch stamped earlier than one already in
        // the log (the wall clock stepped back, here an hour, across a restart) would sort below
        // that floor: hidden from readers as soon as it is written.
        for flush_delay_ms in [0, 100] {
            let dir = tempfile::tempdir().unwrap();
            let mut c = Config::new(dir.path());
            c.flush_delay_ms = flush_delay_ms;
            let log = LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
            };
            let at = |seq| Batch::parse(Batch::encode(&log, seq, &[(1, b"e")]).unwrap()).unwrap();
            let ahead = now_ms() + 3_600_000;
            {
                let mut l = icecore_storage::Log::open(c.clone()).unwrap();
                let b = at(0);
                l.append(&[(meta(&b, false, ahead), &b.bytes[..])]).unwrap();
                l.flush().unwrap();
            }
            let wal = Wal::open(c).unwrap();
            let lsn = wal.append(at(1)).await.unwrap();
            let t = wal.reader.time_ms(lsn).unwrap().unwrap();
            assert!(t >= ahead, "flush_delay_ms {flush_delay_ms}: {t} < {ahead}");
        }
    }

    #[test]
    fn under_write_caching_a_submit_never_waits_for_a_roll() {
        // Why: under write caching the caller is a network worker. A roll seals and syncs the
        // segment and, with no spare ready, zero-fills a whole new one: done on the worker under
        // the log's lock, it stalls that worker and every other one that submits meanwhile. So
        // the batch that rolls goes to the WAL thread, and those after it queue behind it. The
        // thread is held before its group (`WalStats::commit`): a submit returns all the same,
        // the roll not done by it, and so does the next one. (Not timed: a ratio of the
        // submit's time to the write's failed on a loaded runner, 7 ms of 24.)
        let dir = tempfile::tempdir().unwrap();
        let mut c = Config::new(dir.path());
        c.segment_size = 64 << 20;
        c.spares = 0; // every roll zero-fills its segment: slow
        c.flush_delay_ms = 60_000;
        c.flush_bytes = 1 << 30;
        let wal = std::sync::Arc::new(Wal::open(c).unwrap());
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let p = vec![7u8; 4 << 20];
        let batch = |seq| Batch::parse(Batch::encode(&log, seq, &[(1, &p[..])]).unwrap()).unwrap();
        // a submit on a thread of its own, which must return while the WAL thread is held (one
        // that waited for it would never return: a failure, not a hang)
        let submit = |b: Batch| {
            let (tx, rx) = std::sync::mpsc::channel();
            let w = wal.clone();
            std::thread::spawn(move || tx.send(w.submit(b).unwrap()));
            rx.recv_timeout(std::time::Duration::from_secs(30))
                .expect("a submit waited for the WAL thread")
        };
        let held = wal.stats.commit.lock();
        let segments = wal.stats.segments.load(Ordering::Relaxed);
        let mut pending = vec![];
        let mut seq = 0;
        // (written inline, till the one that rolls: it goes to the thread, and waits)
        while pending.is_empty() {
            let mut rx = submit(batch(seq));
            match rx.try_recv() {
                Ok(r) => assert_eq!(r.unwrap(), seq, "in submit order"),
                Err(_) => pending.push((seq, rx)),
            }
            assert_eq!(
                wal.stats.segments.load(Ordering::Relaxed),
                segments,
                "the submit of {seq} rolled the segment itself"
            );
            assert!(seq < 20, "never rolled");
            seq += 1;
        }
        // the next one queues behind it: it returns, and waits too
        let mut rx = submit(batch(seq));
        assert!(rx.try_recv().is_err(), "a batch went before the roll's");
        pending.push((seq, rx));
        drop(held);
        for (seq, rx) in pending {
            assert_eq!(rx.blocking_recv().unwrap().unwrap(), seq, "in submit order");
        }
        assert!(
            wal.stats.segments.load(Ordering::Relaxed) > segments,
            "never rolled"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn under_write_caching_a_submit_never_waits_for_retention() {
        // Why: retention runs on the WAL thread under the log's lock: a manifest write, file
        // renames, and the cleaner's copies, which can roll. A caller arriving meanwhile is a
        // network worker; it queues its batch behind the step instead of blocking on the lock.
        let dir = tempfile::tempdir().unwrap();
        let mut c = Config::new(dir.path());
        c.segment_size = 64 << 20;
        c.spares = 0; // the copy's roll zero-fills its segment: slow
        c.flush_delay_ms = 60_000;
        c.flush_bytes = 1 << 30;
        let wal = Wal::open(c).unwrap();
        // (a WAL thread slow to run after the first append's wake: still on its way to wait
        // for the next request when the test holds the step)
        wal.stats.park_delay_ms.store(3000, Ordering::Relaxed);
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let p = vec![7u8; 4 << 20];
        let at = |seq| Batch::parse(Batch::encode(&log, seq, &[(1, &p[..])]).unwrap()).unwrap();
        let mut seq = 0;
        let copy = loop {
            let b = at(seq);
            let item = [(meta(&b, false, 1), &b.bytes[..])];
            if wal.log.lock().rolls(&item) {
                break vec![(item[0].0.clone(), b.bytes.clone())];
            }
            wal.append(b).await.unwrap();
            seq += 1;
        };
        // the copy held at its start, the gate up (`WalStats::step`, taken here): it cannot go
        // on until the test lets it, so a submit that returns meanwhile did not wait for it
        // (however busy the machine). Not the log's lock: the WAL thread takes that on its way
        // to wait for a request, and held there it would never take the copy in
        let held = wal.stats.step.lock();
        let w = wal.clone();
        let t = crate::clock::now();
        let copied = tokio::spawn(async move { w.copy(copy).await });
        while !*wal.gate.lock() {
            assert!(
                crate::clock::elapsed(t) < std::time::Duration::from_secs(5),
                "never gated"
            );
            std::thread::sleep(std::time::Duration::from_millis(1)); // (the guard stays: no await)
        }
        let (w, b, (tx, submitted)) = (wal.clone(), at(seq + 1), std::sync::mpsc::channel());
        std::thread::spawn(move || tx.send(w.submit(b)));
        let rx = submitted.recv_timeout(std::time::Duration::from_secs(5));
        let rx = rx.expect("the submit waited for retention").unwrap();
        assert!(!copied.is_finished(), "the copy went on");
        drop(held);
        let first = copied.await.unwrap().unwrap();
        assert_eq!(first, seq, "the copy first");
        assert_eq!(
            Wal::durable(rx).await.unwrap(),
            seq + 1,
            "then the queued batch"
        );
    }

    async fn replacing_key(flush_delay_ms: u64) {
        let dir = tempfile::tempdir().unwrap();
        let mut c = Config::new(dir.path());
        c.segment_size = 1 << 20;
        c.flush_delay_ms = flush_delay_ms;
        let wal = Wal::open(c).unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let at = |seq| Batch::parse(Batch::encode(&log, seq, &[(1, b"e")]).unwrap()).unwrap();
        wal.append(at(0)).await.unwrap();
        wal.append_replacing(at(1)).await.unwrap();
        let flags: Vec<bool> = wal
            .reader
            .entries(0, 10)
            .unwrap()
            .iter()
            .map(|e| decode_record_key(&e.meta.key).unwrap().1)
            .collect();
        assert_eq!(flags, [false, true], "flush_delay_ms {flush_delay_ms}");
    }
}

/// Model-based test: random bursts of appends (plain and replacing, queued together so the
/// writer groups them), retention, and an fsync that fails after a random number of syncs.
/// Acks arrive in submit order with consecutive LSNs, each acked batch reads back as logged,
/// and from the first failure on nothing is acknowledged again (Error::Fatal: ack means durable).
#[cfg(test)]
mod model {
    use super::*;
    use crate::proto::{LogId, decode_record_key};
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    enum Op {
        /// a burst of (payload bytes, replaces) submitted before any is awaited
        Burst(Vec<(usize, bool)>),
        Retain(u64),
    }

    /// Why: the writer takes all that is queued into one group, and the log refuses a group
    /// larger than a segment's room, all of it. A burst of more than a segment (many writers
    /// at once, or a page of batches that repair stores together) failed whole, every batch
    /// of it, and failed again when retried together. What does not fit waits for the next
    /// group.
    #[test]
    fn a_burst_of_more_than_a_segment_s_room_is_logged_in_several_groups() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = Config::new(dir.path());
        c.segment_size = 32 << 10;
        let wal = Wal::open(c).unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let payload = vec![7u8; 2000];
        let at = |seq| Batch::parse(Batch::encode(&log, seq, &[(1, &payload[..])]).unwrap());
        // (the writer is held on the log while the burst is queued behind it)
        let held = wal.log.lock();
        let queued: Vec<_> = (0..60)
            .map(|seq| wal.submit(at(seq).unwrap()).unwrap())
            .collect();
        drop(held);
        let lsns: Vec<u64> = (queued.into_iter())
            .map(|rx| rx.blocking_recv().unwrap().expect("a batch of a burst"))
            .collect();
        assert_eq!(
            lsns,
            (lsns[0]..lsns[0] + 60).collect::<Vec<_>>(),
            "in order"
        );
        assert!(
            wal.stats.syncs.load(Ordering::Relaxed) >= 4,
            "120 KB in 28 KB groups"
        );
        // one batch that fits no segment is still refused, alone
        let big = vec![7u8; 40 << 10];
        let big = Batch::parse(Batch::encode(&log, 60, &[(1, &big[..])]).unwrap()).unwrap();
        let (a, b) = (
            wal.submit(big).unwrap(),
            wal.submit(at(61).unwrap()).unwrap(),
        );
        assert!(a.blocking_recv().unwrap().is_err());
        assert!(
            b.blocking_recv().unwrap().is_ok(),
            "the batch queued behind it"
        );
    }

    /// Why: a group must fill a segment's room exactly and no further. A writer that counted
    /// a batch as smaller than its record would hand the log a group it refuses whole; one
    /// that counted it larger, or closed the group a batch early, would spend an fsync more
    /// than the appends needed. Batches whose records are 256 bytes each, 112 to a segment.
    #[test]
    fn a_group_takes_exactly_what_fits_a_segment_s_room() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = Config::new(dir.path());
        c.segment_size = 32 << 10;
        let wal = Wal::open(c).unwrap();
        let log = LogId {
            stream: "stream-of-a-burst".into(),
            writer: "writer-1".into(),
            epoch: 1,
        };
        let at = |seq, len| {
            let payload = vec![7u8; len];
            Batch::parse(Batch::encode(&log, seq, &[(1, &payload[..])]).unwrap()).unwrap()
        };
        let len = (0..200).find(|&len| cost(&at(0, len)) == 256).unwrap();
        assert_eq!(cost(&at(0, len + 8)), 264, "a record is its bytes, to 8");
        let room = (32 << 10) - icecore_storage::SEG_HEADER as usize;
        assert_eq!(room, 112 * 256);
        // the writer is held on the log with a first batch; two segments' worth queue behind
        let held = wal.log.lock();
        let before = wal.stats.syncs.load(Ordering::Relaxed);
        let first = wal.submit(at(0, len)).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(200));
        let queued: Vec<_> = (1..=224)
            .map(|seq| wal.submit(at(seq, len)).unwrap())
            .collect();
        drop(held);
        let lsn = first.blocking_recv().unwrap().unwrap();
        for (i, rx) in queued.into_iter().enumerate() {
            assert_eq!(rx.blocking_recv().unwrap(), Ok(lsn + 1 + i as u64));
        }
        let groups = wal.stats.syncs.load(Ordering::Relaxed) - before;
        assert_eq!(groups, 3, "the first batch, then two groups of 112");
    }

    /// Why: one log and one group commit serve every tenant of a node. With the groups filled in
    /// arrival order, a tenant's small append queued behind another tenant's backlog of several
    /// groups waited for every one of them (an fsync each): the neighbour's backlog was its
    /// latency. Tenant `a` queues three quanta here (seven groups), then tenant `b` one batch:
    /// it is logged after one quantum of `a`'s, and `a`'s batches keep their order.
    #[test]
    fn a_tenant_s_batch_is_not_logged_behind_another_tenant_s_backlog() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = Config::new(dir.path());
        c.segment_size = 32 << 10;
        let wal = Wal::open(c).unwrap();
        let at = |stream: &str, seq| {
            let log = LogId {
                stream: stream.into(),
                writer: "w".into(),
                epoch: 1,
            };
            Batch::parse(Batch::encode(&log, seq, &[(1, &[7u8; 200][..])]).unwrap()).unwrap()
        };
        let quantum = (QUANTUM / cost(&at("a/s", 0))) as u64;
        // the writer is held on the log with a first batch; the rest queue behind it
        let held = wal.log.lock();
        let first = wal.submit(at("a/s", 0)).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(200));
        let backlog: Vec<_> = (1..=3 * quantum)
            .map(|seq| wal.submit(at("a/s", seq)).unwrap())
            .collect();
        let b = wal.submit(at("b/s", 0)).unwrap();
        drop(held);
        let first = first.blocking_recv().unwrap().unwrap();
        let b = b.blocking_recv().unwrap().unwrap();
        // (the first batch is of the same turn, unless the writer logged it before the rest
        // came: a tenant with nothing queued starts a turn anew)
        assert!(
            (quantum..=quantum + 1).contains(&(b - first)),
            "after one turn of a's, a quantum: {} batches, {quantum} to a quantum",
            b - first
        );
        let lsns: Vec<u64> = (backlog.into_iter())
            .map(|rx| rx.blocking_recv().unwrap().unwrap())
            .collect();
        assert!(lsns.windows(2).all(|w| w[0] < w[1]), "a's order is kept");
    }

    /// Why: a retention step (the checkpoint's sync, a seal, a drop) runs after the batches
    /// submitted before it, and the WAL thread stopped taking anything in once it had one: a
    /// tenant's batch submitted just after it waited for another tenant's whole backlog, a
    /// group commit each (the fairness scenario on a loaded disk: the small writer's wait as
    /// long as the neighbours'). It takes its turns as before, and the step still runs after
    /// what came before it.
    #[test]
    fn a_tenant_s_batch_is_not_logged_behind_another_tenant_s_backlog_and_a_step() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = Config::new(dir.path());
        c.segment_size = 32 << 10;
        let wal = Wal::open(c).unwrap();
        let at = |stream: &str, seq| {
            let log = LogId {
                stream: stream.into(),
                writer: "w".into(),
                epoch: 1,
            };
            Batch::parse(Batch::encode(&log, seq, &[(1, &[7u8; 200][..])]).unwrap()).unwrap()
        };
        let quantum = (QUANTUM / cost(&at("a/s", 0))) as u64;
        let held = wal.log.lock();
        let first = wal.submit(at("a/s", 0)).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(200));
        let backlog: Vec<_> = (1..=3 * quantum)
            .map(|seq| wal.submit(at("a/s", seq)).unwrap())
            .collect();
        let (done, step) = oneshot::channel();
        let job = Job::Sync;
        wal.tx.send(Req::Retain { job, done }).unwrap();
        let b = wal.submit(at("b/s", 0)).unwrap();
        drop(held);
        let first = first.blocking_recv().unwrap().unwrap();
        let b = b.blocking_recv().unwrap().unwrap();
        assert!(
            (quantum..=quantum + 1).contains(&(b - first)),
            "after one turn of a's, a quantum: {} batches, {quantum} to a quantum",
            b - first
        );
        let lsns: Vec<u64> = (backlog.into_iter())
            .map(|rx| rx.blocking_recv().unwrap().unwrap())
            .collect();
        assert!(lsns.windows(2).all(|w| w[0] < w[1]), "a's order is kept");
        // (the step after every batch submitted before it: the end it synced is past them)
        let synced = step.blocking_recv().unwrap().unwrap();
        assert!(synced > *lsns.last().unwrap(), "{synced} {lsns:?}");
    }

    /// Why: a retention step that comes while another waits for the batches before it waits in
    /// the channel's place, and the intake with it, until the first has run: then it is
    /// taken in, owing what is queued (all of which came before it). Each step runs after
    /// every batch submitted before it, and the second after the first.
    #[test]
    fn a_second_step_waits_for_the_first_and_both_for_the_batches_before_them() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = Config::new(dir.path());
        c.segment_size = 32 << 10;
        let wal = Wal::open(c).unwrap();
        let at = |stream: &str, seq| {
            let log = LogId {
                stream: stream.into(),
                writer: "w".into(),
                epoch: 1,
            };
            Batch::parse(Batch::encode(&log, seq, &[(1, &[7u8; 200][..])]).unwrap()).unwrap()
        };
        let step = || {
            let (done, step) = oneshot::channel();
            wal.tx
                .send(Req::Retain {
                    job: Job::Sync,
                    done,
                })
                .unwrap();
            step
        };
        let held = wal.log.lock();
        let first = wal.submit(at("a/s", 0)).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(200));
        let backlog: Vec<_> = (1..=300)
            .map(|seq| wal.submit(at("a/s", seq)).unwrap())
            .collect();
        let one = step();
        let b = wal.submit(at("b/s", 0)).unwrap();
        let two = step();
        let c = wal.submit(at("c/s", 0)).unwrap();
        drop(held);
        first.blocking_recv().unwrap().unwrap();
        let last = (backlog.into_iter())
            .map(|rx| rx.blocking_recv().unwrap().unwrap())
            .max()
            .unwrap();
        let b = b.blocking_recv().unwrap().unwrap();
        let (one, two) = (one.blocking_recv().unwrap(), two.blocking_recv().unwrap());
        let (one, two) = (one.unwrap(), two.unwrap());
        assert!(one > last, "the first step after the backlog: {one} {last}");
        assert!(
            two > b && two >= one,
            "the second after b and the first: {two} {b} {one}"
        );
        // (and what came after the second waited for it: the intake stopped there)
        let c = c.blocking_recv().unwrap().unwrap();
        assert!(c >= two, "{c} {two}");
    }

    /// Why: an early seal is a roll, and a roll that finds no spare segment zero-fills one on
    /// the WAL thread, a gigabyte in production, with every append of the node behind it. A
    /// segment that fills has to roll; one sealed early to save RAM does not: it waits for
    /// the spare.
    #[tokio::test]
    async fn an_early_seal_waits_for_a_spare_segment() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = Config::new(dir.path());
        (c.segment_size, c.prealloc_bytes_per_s) = (1 << 20, 1); // a spare takes days
        let wal = Wal::open(c).unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let segments = || wal.stats.segments.load(Ordering::Relaxed);
        // (whatever spare the log opened with is used up by the first seals)
        for seq in 0..4 {
            let b = Batch::parse(Batch::encode(&log, seq, &[(1, &[7u8; 100][..])]).unwrap());
            Wal::durable(wal.submit(b.unwrap()).unwrap()).await.unwrap();
            let before = segments();
            wal.seal().await.unwrap();
            if segments() == before {
                assert!(!wal.log.lock().spare_ready());
                assert!(wal.active_bytes() > 0, "the segment and its records stay");
                return;
            }
        }
        panic!("sealed four times with no spare: {}", segments());
    }

    /// Why: under write caching a roll diverts every caller to the WAL thread, which is one
    /// thread for the whole node. Once the roll and what queued behind it are done the
    /// callers must write for themselves again: a gate that stayed up would be every append
    /// of the node through one thread from the first roll on.
    #[test]
    fn under_write_caching_the_gate_is_lifted_once_the_roll_s_queue_is_logged() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = Config::new(dir.path());
        c.segment_size = 32 << 10;
        c.flush_delay_ms = 60_000;
        let wal = Wal::open(c).unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let segments = wal.stats.segments.load(Ordering::Relaxed);
        for seq in 0..40 {
            let b = Batch::encode(&log, seq, &[(1, &[7u8; 2000][..])]).unwrap();
            let rx = wal.submit(Batch::parse(b).unwrap()).unwrap();
            assert_eq!(rx.blocking_recv().unwrap(), Ok(seq));
        }
        assert!(
            wal.stats.segments.load(Ordering::Relaxed) > segments,
            "never rolled"
        );
        let end = crate::clock::now() + std::time::Duration::from_secs(5);
        while *wal.gate.lock() {
            assert!(crate::clock::now() < end, "the gate stays up");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    /// A WAL with the commit delay, and the lock its data syncs wait for.
    fn delayed(
        dir: &std::path::Path,
        us: u64,
        siblings: usize,
    ) -> (Wal, Arc<std::sync::Mutex<()>>) {
        let mut c = Config::new(dir);
        // (small segments: tests that run at once each make one, and 1 GiB each filled a disk)
        c.segment_size = 4 << 20;
        let sync = Arc::new(std::sync::Mutex::new(()));
        c.failpoints.hold_data_sync = Some(sync.clone());
        let wait = std::time::Duration::from_micros(us);
        (Wal::open_with(c, Delay { wait, siblings }).unwrap(), sync)
    }

    fn at(seq: u64) -> Batch {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::parse(Batch::encode(&log, seq, &[(1, &[7u8; 100][..])]).unwrap()).unwrap()
    }

    /// (waits begun, waits that ran out)
    fn waits(wal: &Wal) -> (u64, u64) {
        let s = &wal.stats;
        (
            s.waits.load(Ordering::Relaxed),
            s.waits_out.load(Ordering::Relaxed),
        )
    }

    /// Logs batch 0 alone, then batches 1 and 2 as one group whose write and fsync take at
    /// least `ms`; returns the syncs before the next group (batch 3 on). Each step waits for the
    /// WAL thread to be where it must be, not for time to pass: a loaded machine changes how
    /// long, never which group a batch is in.
    fn first_group(wal: &Wal, sync: &std::sync::Mutex<()>, ms: u64) -> u64 {
        // batch 0 in its fsync (the thread holds the log throughout: seen for 100 ms on end,
        // which a look at the flush deadline never holds it)
        let syncing = sync.lock().unwrap();
        let zero = wal.submit(at(0)).unwrap();
        let mut held_since = crate::clock::now();
        while crate::clock::elapsed(held_since) < std::time::Duration::from_millis(100) {
            if wal.log.try_lock().is_some() {
                held_since = crate::clock::now();
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        // 1 and 2 queue behind it, and are taken together once it is logged; they are held
        // before their commit until their fsync is held too
        let held = wal.stats.commit.lock();
        let group: Vec<_> = (1..3).map(|seq| wal.submit(at(seq)).unwrap()).collect();
        drop(syncing);
        assert_eq!(zero.blocking_recv().unwrap(), Ok(0));
        let syncing = sync.lock().unwrap();
        drop(held);
        std::thread::sleep(std::time::Duration::from_millis(ms));
        drop(syncing);
        for (i, rx) in group.into_iter().enumerate() {
            assert_eq!(rx.blocking_recv().unwrap(), Ok(1 + i as u64));
        }
        wal.stats.syncs.load(Ordering::Relaxed)
    }

    /// Why: the rule, whatever the machine's speed. A wait pays only while others are coming,
    /// so none after a group smaller than `commit_siblings` (a writer alone, or few: their
    /// appends would wait for a group that would not grow much). It pays only while an fsync
    /// costs more than it, so no longer than the fsync before (on tmpfs a 2 ms wait cut the
    /// many-streams benchmark's appends/s from 15.5-18.2k to 14.4-14.9k), and at most `commit_delay_us`.
    #[test]
    fn the_wait_is_the_delay_capped_by_the_fsync_before_once_a_group_held_commit_siblings() {
        let ms = std::time::Duration::from_millis;
        let d = Delay {
            wait: ms(4),
            siblings: 3,
        };
        for (group, took, want) in [
            (0, ms(9), None),
            (2, ms(9), None),
            (3, ms(9), Some(ms(4))),
            (9, ms(9), Some(ms(4))),
            (3, ms(1), Some(ms(1))),
            (3, ms(0), None),
        ] {
            assert_eq!(d.after(group, took), want, "{group} {took:?}");
        }
        let off = Delay {
            wait: ms(0),
            siblings: 3,
        };
        assert_eq!(off.after(9, ms(9)), None, "commit_delay_us 0");
    }

    /// Why: a writer alone on an idle node would wait for nobody on every append; each of its
    /// groups is one batch, below `commit_siblings`: no wait is begun.
    #[test]
    fn a_lone_writer_s_appends_do_not_wait_for_the_commit_delay() {
        let dir = tempfile::tempdir().unwrap();
        let (wal, _) = delayed(dir.path(), 2_000_000, 2);
        for seq in 0..3 {
            let rx = wal.submit(at(seq)).unwrap();
            assert_eq!(rx.blocking_recv().unwrap(), Ok(seq));
        }
        assert_eq!(waits(&wal), (0, 0));
    }

    /// Why: a group smaller than `commit_siblings` is no queue (two batches, `commit_siblings`
    /// 3): the append after it is not held, whatever the fsync before took. Found by
    /// cargo-mutants (`&&` -> `||` in the rule), which the lone writer alone left alive.
    #[test]
    fn after_a_group_smaller_than_commit_siblings_an_append_is_not_held() {
        let dir = tempfile::tempdir().unwrap();
        let (wal, sync) = delayed(dir.path(), 10_000_000, 3);
        first_group(&wal, &sync, 200);
        assert_eq!(wal.submit(at(3)).unwrap().blocking_recv().unwrap(), Ok(3));
        assert_eq!(waits(&wal), (0, 0));
    }

    /// Why: under a queue (the group before held `commit_siblings`), the WAL thread waits
    /// before the next group's write and fsync, and what comes meanwhile joins that group: a
    /// disk whose flushes are the bottleneck takes fewer, larger ones. Without the wait the
    /// first batch of a round is a group, and fsync, of its own. The fsync before is held 3 s,
    /// so the wait may last that long; the second batch comes 50 ms in.
    #[test]
    fn under_a_queue_the_commit_delay_lets_later_appends_join_the_group() {
        let dir = tempfile::tempdir().unwrap();
        let (wal, sync) = delayed(dir.path(), 10_000_000, 2);
        let syncs = first_group(&wal, &sync, 3000);
        let a = wal.submit(at(3)).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(50));
        let b = wal.submit(at(4)).unwrap();
        assert_eq!(a.blocking_recv().unwrap(), Ok(3));
        assert_eq!(b.blocking_recv().unwrap(), Ok(4));
        assert_eq!(
            wal.stats.syncs.load(Ordering::Relaxed) - syncs,
            1,
            "one group"
        );
        assert_eq!(waits(&wal), (1, 0), "a wait, ended by the second batch");
    }

    /// Why: the appends a node has in flight come back about as many as the group before held
    /// (each writer waits for its ack, then sends its next). A fixed wait held every group the
    /// whole delay, also once they had all come: at 4 writers the many-streams benchmark's appends/s
    /// fell from 4.4k to 2.5k. The wait ends once as many as the group before have come, not
    /// when it runs out.
    #[test]
    fn the_commit_delay_ends_once_as_many_as_the_group_before_have_come() {
        let dir = tempfile::tempdir().unwrap();
        let (wal, sync) = delayed(dir.path(), 10_000_000, 2);
        let syncs = first_group(&wal, &sync, 3000);
        let next: Vec<_> = (3..5).map(|seq| wal.submit(at(seq)).unwrap()).collect();
        for (i, rx) in next.into_iter().enumerate() {
            assert_eq!(rx.blocking_recv().unwrap(), Ok(3 + i as u64));
        }
        assert_eq!(
            wal.stats.syncs.load(Ordering::Relaxed) - syncs,
            1,
            "one group"
        );
        assert_eq!(waits(&wal), (1, 0), "ended by the count, not run out");
    }

    /// Why: the WAL thread waits what the rule says (`Delay::after`): the fsync before's time
    /// (200 ms held here), not `commit_delay_us` (120 s). A wait that ran to the delay would
    /// hold this append two minutes; the bound is half of that, which no machine's load makes
    /// of a 200 ms wait.
    #[test]
    fn the_commit_delay_runs_out_at_the_fsync_before_s_time() {
        let dir = tempfile::tempdir().unwrap();
        let (wal, sync) = delayed(dir.path(), 120_000_000, 2);
        first_group(&wal, &sync, 200);
        let t = crate::clock::now();
        assert_eq!(wal.submit(at(3)).unwrap().blocking_recv().unwrap(), Ok(3));
        let took = crate::clock::elapsed(t);
        assert!(took < std::time::Duration::from_secs(60), "{took:?}");
        assert_eq!(waits(&wal), (1, 1), "a wait, run out");
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        prop::collection::vec(
            prop_oneof![
                6 => prop::collection::vec((0usize..3000, any::<bool>()), 1..6).prop_map(Op::Burst),
                1 => (16u64..128).prop_map(|k| Op::Retain(k << 10)),
            ],
            1..24,
        )
    }

    fn run(
        caching: bool,
        delay: bool,
        fail_after: Option<u64>,
        ops: Vec<Op>,
    ) -> Result<(), TestCaseError> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut c = Config::new(dir.path());
        c.segment_size = 32 << 10;
        c.failpoints.fail_data_sync_after = fail_after;
        if caching {
            // flush_bytes small enough that appends sync inline: the fsyncs happen in the test's order
            c.flush_delay_ms = 60_000;
            c.flush_bytes = 4 << 10;
        }
        // every group after a first waits for more to join: acks still follow its fsync
        let wait = std::time::Duration::from_micros(2_000);
        let delay = if delay {
            Delay { wait, siblings: 1 }
        } else {
            Delay::default()
        };
        let wal = Wal::open_with(c, delay).unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let mut logged: Vec<(bytes::Bytes, bool)> = vec![];
        let mut first = 0;
        let mut failed = false;
        let mut seq = 0u64;
        rt.block_on(async {
            for op in ops {
                match op {
                    Op::Burst(bs) => {
                        let mut rxs = vec![];
                        for (n, replaces) in bs {
                            let p: Vec<u8> = (0..n).map(|i| (seq as usize + i) as u8).collect();
                            let b =
                                Batch::parse(Batch::encode(&log, seq, &[(seq, &p[..])]).unwrap())
                                    .unwrap();
                            seq += 1;
                            let bytes = b.bytes.clone();
                            // under write caching a deferred fsync can fail on the WAL thread
                            failed |= wal.fatal.load(Ordering::Acquire);
                            match wal.submit_as(b, replaces) {
                                Ok(rx) => rxs.push((rx, bytes, replaces, failed)),
                                // under write caching an append fails at once, fencing the rest
                                Err(_) => prop_assert!(
                                    failed || wal.fatal.load(Ordering::Acquire),
                                    "refused before any failure"
                                ),
                            }
                        }
                        for (rx, bytes, replaces, after) in rxs {
                            match Wal::durable(rx).await {
                                Ok(lsn) => {
                                    prop_assert!(!after, "acked after an fsync failed");
                                    prop_assert_eq!(
                                        lsn,
                                        logged.len() as u64,
                                        "acks in submit order"
                                    );
                                    logged.push((bytes, replaces));
                                }
                                Err(_) => {
                                    prop_assert!(
                                        fail_after.is_some(),
                                        "an append failed with no fault"
                                    );
                                    failed = true;
                                }
                            }
                        }
                        if failed {
                            prop_assert!(
                                wal.fatal.load(Ordering::Acquire),
                                "a failed fsync fences the wal"
                            );
                        }
                    }
                    Op::Retain(max) => {
                        failed |= wal.fatal.load(Ordering::Acquire);
                        let (segs, n, _) = wal.retirable(Some(max), None);
                        let end = segs[..n].last().map_or(0, |s| s.end);
                        match wal.drop_until(end).await {
                            Ok(f) => {
                                prop_assert!(!failed && f >= first);
                                first = f;
                            }
                            Err(e) => prop_assert!(
                                fail_after.is_some(),
                                "retention failed with no fault: {e}"
                            ),
                        }
                    }
                }
                for (lsn, (bytes, replaces)) in logged.iter().enumerate().skip(first as usize) {
                    let r = wal.reader.read(lsn as u64).unwrap().unwrap();
                    prop_assert_eq!(&r.payload[..], &bytes[..]);
                    prop_assert_eq!(
                        decode_record_key(&r.meta.key).unwrap(),
                        (log.clone(), *replaces)
                    );
                }
            }
            Ok(())
        })
    }

    proptest! {

        #[test]
        fn the_wal_acks_in_order_and_never_after_a_failed_fsync(
            fail_after in prop::option::of(0u64..12), ops in ops(),
        ) {
            run(false, false, fail_after, ops)?;
        }

        #[test]
        fn with_a_commit_delay_the_wal_acks_in_order_and_never_after_a_failed_fsync(
            fail_after in prop::option::of(0u64..12), ops in ops(),
        ) {
            run(false, true, fail_after, ops)?;
        }

        #[test]
        fn under_write_caching_the_wal_acks_in_order_and_never_after_a_failed_fsync(
            fail_after in prop::option::of(0u64..12), ops in ops(),
        ) {
            run(true, false, fail_after, ops)?;
        }
    }
}

/// `Fair` against what it promises: every item comes out once and a tenant's in its order, a
/// group is what fits and no less, and of two tenants with a backlog neither is served more
/// than a quantum and a batch ahead of the other.
#[cfg(test)]
mod model_fair {
    use super::*;
    use proptest::prelude::*;

    const MAX: usize = 3 * QUANTUM;
    type Item = (usize, usize, usize); // tenant, its nth, cost

    fn push(f: &mut Fair<Item>, item: Item) {
        const NAMES: [&str; 4] = ["a", "b", "c", "d"];
        f.push(item.2, item, |i| NAMES[i.0]);
    }

    #[test]
    fn a_stream_s_tenant_is_its_name_up_to_the_first_slash() {
        assert_eq!(tenant("acme/sessions/1"), "acme");
        assert_eq!(tenant("orders"), "orders");
        assert_eq!(tenant("/x"), "");
    }

    proptest! {
        /// Pushes and takes in any order.
        #[test]
        fn every_item_comes_out_once_in_its_tenant_s_order_in_groups_that_fit(
            ops in prop::collection::vec(
                prop_oneof![
                    3 => (0usize..4, 1usize..MAX).prop_map(Some),
                    1 => Just(None),
                ],
                1..200,
            ),
            room in MAX..8 * MAX,
        ) {
            let mut f = Fair::new();
            let (mut pushed, mut taken) = ([0usize; 4], [0usize; 4]);
            let check = |f: &mut Fair<Item>, taken: &mut [usize; 4], pushed: &[usize; 4]| {
                let group = f.take(room);
                let size: usize = group.iter().map(|i| i.2).sum();
                prop_assert!(size <= room, "a group fits");
                for (t, nth, _) in group {
                    prop_assert_eq!(nth, taken[t], "a tenant's order");
                    taken[t] += 1;
                }
                // (a batch is at most MAX: what is left did not fit)
                prop_assert!(f.is_empty() || size + MAX > room, "a group is full");
                prop_assert_eq!(f.is_empty(), *taken == *pushed);
                Ok(())
            };
            for op in ops {
                match op {
                    Some((t, cost)) => {
                        push(&mut f, (t, pushed[t], cost));
                        pushed[t] += 1;
                    }
                    None => check(&mut f, &mut taken, &pushed)?,
                }
            }
            while !f.is_empty() {
                check(&mut f, &mut taken, &pushed)?;
            }
            prop_assert_eq!(taken, pushed);
            prop_assert!(f.queues.len() <= 4 && f.take(room).is_empty());
            prop_assert!(f.queues.is_empty(), "a tenant with nothing queued holds nothing");
        }

        /// A backlog of each tenant, then groups until it is gone: while two tenants both have
        /// batches left, their bytes logged are within a quantum and a batch of each other.
        #[test]
        fn tenants_with_a_backlog_are_served_within_a_quantum_and_a_batch_of_each_other(
            costs in prop::collection::vec(prop::collection::vec(1usize..MAX, 1..40), 2..5),
            room in MAX..8 * MAX,
        ) {
            let mut f = Fair::new();
            let mut left: Vec<usize> = costs.iter().map(Vec::len).collect();
            for n in 0..40 {
                for (t, c) in costs.iter().enumerate() {
                    if let Some(&cost) = c.get(n) {
                        push(&mut f, (t, n, cost));
                    }
                }
            }
            let mut served = vec![0usize; costs.len()];
            while !f.is_empty() {
                for (t, _, cost) in f.take(room) {
                    served[t] += cost;
                    left[t] -= 1;
                    for (a, b) in (0..costs.len()).flat_map(|a| (0..a).map(move |b| (a, b))) {
                        if left[a] > 0 && left[b] > 0 {
                            prop_assert!(
                                served[a].abs_diff(served[b]) <= QUANTUM + MAX,
                                "served {served:?} with {left:?} left"
                            );
                        }
                    }
                }
            }
        }
    }

    /// Why: a group that stops one batch short of a segment's room spends an fsync more
    /// than the appends needed, at every group of a backlog.
    #[test]
    fn a_group_takes_a_batch_that_fills_the_room_exactly() {
        let mut f = Fair::new();
        for n in 0..25 {
            push(&mut f, (0, n, 10));
        }
        let sizes: Vec<usize> = (0..3).map(|_| f.take(100).len()).collect();
        assert_eq!(sizes, [10, 10, 5]);
    }

    /// A batch larger than a group's room is handed over alone (the log refuses it, and only
    /// it), and one larger than a quantum waits for the turns that pay for it.
    #[test]
    fn a_batch_larger_than_the_room_is_a_group_of_its_own() {
        let mut f = Fair::new();
        push(&mut f, (0, 0, 10));
        push(&mut f, (0, 1, 500));
        push(&mut f, (0, 2, 10));
        push(&mut f, (1, 0, 4 * QUANTUM));
        let groups: Vec<Vec<Item>> = (0..4).map(|_| f.take(100)).collect();
        assert_eq!(
            groups,
            [
                vec![(0, 0, 10)],
                vec![(0, 1, 500)],
                vec![(0, 2, 10)],
                vec![(1, 0, 4 * QUANTUM)]
            ]
        );
        assert!(f.take(100).is_empty() && f.is_empty());
    }
}

/// The WAL's own steps, each against what its callers (`node.rs`, `store.rs`) rely on.
#[cfg(test)]
mod props_steps {
    use super::*;
    use crate::proto::LogId;

    fn wal(dir: &std::path::Path, edit: impl FnOnce(&mut Config)) -> Wal {
        let mut c = Config::new(dir);
        c.segment_size = 32 << 10;
        edit(&mut c);
        Wal::open(c).unwrap()
    }

    fn at(seq: u64, len: usize) -> Batch {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::parse(Batch::encode(&log, seq, &[(1, &vec![7u8; len][..])]).unwrap()).unwrap()
    }

    /// `_count` and `_sum` of a histogram.
    fn count_sum(h: &Histogram) -> (u64, u64) {
        let mut out = String::new();
        h.render(&mut out, "h", "", 1.0);
        let v = |name: &str| {
            let l = out.lines().find(|l| l.starts_with(name)).unwrap();
            l.split(' ').nth(1).unwrap().parse::<f64>().unwrap() as u64
        };
        (v("h_count"), v("h_sum"))
    }

    /// Why: the node refuses a batch no segment holds before it claims its dedup ids; one
    /// let through is refused by the log after the claim (the node fences), and one refused
    /// that fits is an append lost.
    #[test]
    fn a_batch_fits_only_if_a_segment_holds_it() {
        let dir = tempfile::tempdir().unwrap();
        let wal = wal(dir.path(), |_| {});
        assert!(wal.fits(&at(0, 1000)));
        assert!(!wal.fits(&at(0, 40 << 10)));
    }

    /// Why: a node that shuts down while its tasks still hold the WAL closes it so that the
    /// next open of the directory (a restart in the same process) goes ahead; a write after
    /// the close would land in a log the next open owns.
    #[tokio::test]
    async fn a_closed_wal_refuses_appends_and_frees_its_directory() {
        let dir = tempfile::tempdir().unwrap();
        let w = wal(dir.path(), |_| {});
        w.append(at(0, 10)).await.unwrap();
        w.close();
        assert!(w.append(at(1, 10)).await.is_err(), "appended after close");
        let again = wal(dir.path(), |_| {});
        assert_eq!(again.append(at(1, 10)).await.unwrap(), 1);
    }

    /// Why: a segment sealed early lets its batches leave RAM, and the LSN returned is where
    /// the next record goes. With a spare ready the seal happens; with none it waits
    /// (`an_early_seal_waits_for_a_spare_segment`).
    #[tokio::test]
    async fn an_early_seal_with_a_spare_ready_seals_the_active_segment() {
        let dir = tempfile::tempdir().unwrap();
        let wal = wal(dir.path(), |c| c.spares = 0); // (no pool: always ready)
        wal.append(at(0, 100)).await.unwrap();
        assert_eq!(wal.seal().await.unwrap(), 1);
        assert_eq!(wal.retirable(None, None).0.len(), 1, "sealed");
        assert_eq!(wal.active_bytes(), 0);
    }

    /// Why: a delete's scrub seals the active segment when asked, so that what it held can be
    /// dropped; unasked, the segment stays active.
    #[tokio::test]
    async fn a_scrub_seals_the_active_segment_only_when_asked() {
        let dir = tempfile::tempdir().unwrap();
        let wal = wal(dir.path(), |c| c.spares = 0);
        wal.append(at(0, 100)).await.unwrap();
        wal.scrub(false).await.unwrap();
        assert!(wal.retirable(None, None).0.is_empty(), "sealed unasked");
        wal.scrub(true).await.unwrap();
        assert_eq!(wal.retirable(None, None).0.len(), 1, "not sealed");
    }

    /// Why: under write caching a checkpoint covers only what `sync` made durable, up to the
    /// LSN it returns; a sync that returned without syncing would let it cover unsynced bytes.
    #[tokio::test]
    async fn under_write_caching_sync_makes_the_written_durable_up_to_the_next_lsn() {
        let dir = tempfile::tempdir().unwrap();
        let wal = wal(dir.path(), |c| {
            (c.flush_delay_ms, c.flush_bytes) = (60_000, 1 << 30)
        });
        for seq in 0..2 {
            wal.append(at(seq, 100)).await.unwrap();
        }
        let before = wal.stats.syncs.load(Ordering::Relaxed);
        assert_eq!(wal.sync().await.unwrap(), 2);
        assert!(
            wal.stats.syncs.load(Ordering::Relaxed) > before,
            "not synced"
        );
    }

    /// Why: under write caching (`flush_delay_ms > 0`) the caller writes its batch and has
    /// its LSN at once: an append does not wait for the WAL thread, busy or not (here on its
    /// way to wait for the next request).
    #[test]
    fn under_write_caching_a_batch_is_written_on_the_caller() {
        let dir = tempfile::tempdir().unwrap();
        let wal = wal(dir.path(), |c| {
            (c.flush_delay_ms, c.flush_bytes) = (60_000, 1 << 30)
        });
        wal.stats.park_delay_ms.store(3000, Ordering::Relaxed);
        let first = wal.submit(at(0, 100)).unwrap(); // (wakes the thread: then it parks)
        assert_eq!(first.blocking_recv().unwrap(), Ok(0));
        let mut rx = wal.submit(at(1, 100)).unwrap();
        assert_eq!(rx.try_recv(), Ok(Ok(1)), "waited for the WAL thread");
    }

    /// Why: under write caching durability rests on the replicas only until the deferred
    /// fsync, which the WAL thread runs once it falls due, with no request to wake it.
    #[test]
    fn under_write_caching_the_deferred_fsync_runs_when_due() {
        let dir = tempfile::tempdir().unwrap();
        let wal = wal(dir.path(), |c| {
            (c.flush_delay_ms, c.flush_bytes) = (20, 1 << 30)
        });
        // (the WAL thread waits for a request with no deadline: only the write's wake, the
        // first unsynced write moved the deadline, starts its timer)
        std::thread::sleep(std::time::Duration::from_millis(200));
        let before = wal.stats.syncs.load(Ordering::Relaxed);
        let commits = count_sum(&wal.stats.commits.seconds).0;
        let rx = wal.submit(at(0, 100)).unwrap();
        assert_eq!(rx.blocking_recv().unwrap(), Ok(0));
        // due 20 ms on, the thread takes the fsync out of the log (`begin_flush`): that is
        // this code's to keep, while how long the fsync then takes is the disk's (CI: seconds)
        let end = crate::clock::now() + std::time::Duration::from_secs(5);
        while wal.log.lock().flush_due().is_some() {
            assert!(crate::clock::now() < end, "not begun when due");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        while wal.stats.syncs.load(Ordering::Relaxed) == before {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert_eq!(count_sum(&wal.stats.commits.seconds).0, commits + 1);
    }

    /// Why: retention drops what `retirable` names, by bytes or by age before now, and gets
    /// the new first LSN back; a delete's drop takes the segments with it.
    #[tokio::test]
    async fn retention_drops_what_its_bounds_name_and_returns_the_new_first_lsn() {
        let dir = tempfile::tempdir().unwrap();
        let wal = wal(dir.path(), |_| {});
        let mut seq = 0;
        while wal.retirable(None, None).0.len() < 2 {
            wal.append(at(seq, 2000)).await.unwrap();
            seq += 1;
        }
        let (segs, n, total) = wal.retirable(Some(0), None);
        assert!(segs.len() >= 2 && n == segs.len(), "{n} of {}", segs.len());
        assert_eq!(total, wal.stats.log_bytes.load(Ordering::Relaxed));
        assert_eq!(wal.retirable(None, None).1, 0, "no bound drops nothing");
        assert_eq!(wal.retirable(None, Some(3_600_000)).1, 0, "all younger");
        std::thread::sleep(std::time::Duration::from_millis(5));
        assert_eq!(wal.retirable(None, Some(0)).1, n, "all older than now");
        let end = segs[n - 1].end;
        let segments = wal.stats.segments.load(Ordering::Relaxed);
        assert_eq!(wal.drop_removing(end).await.unwrap(), end);
        assert_eq!(
            wal.stats.segments.load(Ordering::Relaxed),
            segments - n as u64
        );
        assert!(wal.retirable(None, None).0.is_empty());
    }

    /// Why: `icecore_wal_commit_seconds` and `_bytes` are one observation per fsync, of the
    /// bytes it made durable; a step that synced nothing is no commit.
    #[tokio::test]
    async fn each_fsync_is_one_commit_of_the_bytes_it_made_durable() {
        let dir = tempfile::tempdir().unwrap();
        let wal = wal(dir.path(), |_| {});
        let s = &wal.stats;
        let syncs = s.syncs.load(Ordering::Relaxed);
        let synced = s.synced_bytes.load(Ordering::Relaxed);
        for seq in 0..3 {
            wal.append(at(seq, 100)).await.unwrap();
        }
        wal.drop_until(0).await.unwrap(); // (nothing to sync or drop)
        let (count, bytes) = count_sum(&s.commits.bytes);
        assert_eq!(count, 3);
        assert_eq!(count, s.syncs.load(Ordering::Relaxed) - syncs);
        assert_eq!(bytes, s.synced_bytes.load(Ordering::Relaxed) - synced);
        assert!(bytes > 0);
    }

    /// Why: a drop that leaves files says so in the log (the next open removes them).
    #[test]
    fn a_drop_that_left_files_says_so() {
        let ((), said) = crate::store::props_recovery::logged(|| say_unremoved(1, 3));
        assert!(said.contains("2 dropped segment files"), "{said}");
    }

    /// Why: under write caching, `Wal::sync` (run by every checkpoint before a drop, an earlier change)
    /// must run its fsync off `log.lock()` and without raising the gate, so appends keep going
    /// while the fsync is in flight.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[allow(clippy::await_holding_lock)]
    async fn a_write_caching_wal_sync_does_not_block_appends_while_fsync_runs() {
        let dir = tempfile::tempdir().unwrap();
        let hold = Arc::new(std::sync::Mutex::new(()));
        let wal = wal(dir.path(), |c| {
            c.flush_delay_ms = 60_000;
            c.flush_bytes = 1 << 30;
            c.failpoints.hold_data_sync = Some(hold.clone());
        });
        // Nothing unsynced: sync is a no-op.
        let _ = wal.sync().await.unwrap();

        // Append one batch so `wal.sync()` has an fsync to run, and hold the fsync.
        wal.append(at(0, 64)).await.unwrap();
        let held = hold.lock().unwrap();
        let w = wal.clone();
        let sync = tokio::spawn(async move { w.sync().await });
        // the WAL thread took the fsync out of the log (`begin_flush`): it is held in it
        while wal.log.lock().flush_due().is_some() {
            std::thread::yield_now();
        }
        // An append must still complete immediately while `wal.sync()` is blocked in fsync.
        let got =
            tokio::time::timeout(std::time::Duration::from_millis(500), wal.append(at(1, 64)))
                .await;
        drop(held);
        let synced = sync.await.unwrap().unwrap();
        assert_eq!(
            got.expect("append stalled while write-caching Wal::sync held fsync")
                .unwrap(),
            1
        );
        // the LSN a sync returns is durable (the archive's bound, `Archive::pass`): the batch
        // written while its fsync ran is not
        assert_eq!(synced, 1, "sync covered a batch written during its fsync");
    }

    /// Why: the sync run off the log's lock is fatal when its fsync fails, as one under it (ack
    /// means durable): it is not retried, the log refuses every later write and sync, and no
    /// checkpoint or archive pass takes it for durable.
    #[tokio::test]
    async fn a_write_caching_sync_whose_fsync_fails_fences_the_wal() {
        let dir = tempfile::tempdir().unwrap();
        let wal = wal(dir.path(), |c| {
            (c.flush_delay_ms, c.flush_bytes) = (60_000, 1 << 30);
            c.failpoints.fail_data_sync_after = Some(0);
        });
        wal.append(at(0, 64)).await.unwrap(); // written, its fsync deferred
        assert!(wal.sync().await.is_err(), "a failed fsync synced");
        assert!(wal.fatal.load(Ordering::Acquire), "not fenced");
        assert!(wal.sync().await.is_err(), "a second sync retried the fsync");
        assert!(wal.append(at(1, 64)).await.is_err(), "appended after it");
    }

    /// Why: a frame's stash that crosses twice `flush_bytes` is queued to the WAL thread at its
    /// hold's end (`Wal::drain`), not synced on the caller under the log's lock, with the gate
    /// down as it is when nothing else is queued (the test above reaches `drain` gated).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[allow(clippy::await_holding_lock)]
    async fn a_held_frame_past_twice_flush_bytes_queues_off_caller_thread() {
        let dir = tempfile::tempdir().unwrap();
        let hold = Arc::new(std::sync::Mutex::new(()));
        let wal = wal(dir.path(), |c| {
            (c.flush_delay_ms, c.flush_bytes) = (60_000, 256);
            c.failpoints.hold_data_sync = Some(hold.clone());
        });
        let held = hold.lock().unwrap();
        let w = wal.clone();
        let rx = tokio::time::timeout(
            std::time::Duration::from_millis(500),
            tokio::task::spawn_blocking(move || {
                let _h = w.hold();
                w.submit(at(0, 1024)).unwrap()
            }),
        )
        .await
        .expect("drain blocked the caller thread in fdatasync")
        .unwrap();
        drop(held);
        assert_eq!(Wal::durable(rx).await.unwrap(), 0);
    }

    /// Why: a frame's replicates coalesce while its own first poll holds the WAL
    /// (`Node::replicate_to` reads `is_held`); a node-wide flag deferred every other task's
    /// replicates too while any frame was polled (on a multi-thread runtime: no inline send,
    /// one sender per peer), so the hold is the polling task's alone, and ends with the poll.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn only_the_frame_being_polled_sees_its_hold() {
        let dir = tempfile::tempdir().unwrap();
        let wal = wal(dir.path(), |c| c.flush_delay_ms = 100);
        let (mine, other) = wal
            .held(async {
                let other = std::thread::scope(|s| s.spawn(|| wal.is_held()).join().unwrap());
                (wal.is_held(), other)
            })
            .await;
        assert!(mine, "the frame's own poll does not see its hold");
        assert!(!other, "another thread sees a hold it is not in");
        assert!(!wal.is_held(), "the hold outlived its poll");
    }

    /// Why: under write caching, an append (single or held frame) that crosses `2 * flush_bytes`
    /// must queue to the WAL thread rather than calling `sync_active()` synchronously on the
    /// Tokio runtime thread while holding `log.lock()`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[allow(clippy::await_holding_lock)]
    async fn a_write_caching_append_past_twice_flush_bytes_queues_off_caller_thread() {
        let dir = tempfile::tempdir().unwrap();
        let hold = Arc::new(std::sync::Mutex::new(()));
        let wal = wal(dir.path(), |c| {
            (c.flush_delay_ms, c.flush_bytes) = (60_000, 256);
            c.failpoints.hold_data_sync = Some(hold.clone());
        });
        let held = hold.lock().unwrap();
        // Single submit path (`submit_as`)
        let w = wal.clone();
        let rx0 = tokio::time::timeout(
            std::time::Duration::from_millis(500),
            tokio::task::spawn_blocking(move || w.submit(at(0, 1024)).unwrap()),
        )
        .await
        .expect("submit_as blocked caller thread in fdatasync")
        .unwrap();
        // Held frame path (`drain`)
        let w = wal.clone();
        let rx1 = tokio::time::timeout(
            std::time::Duration::from_millis(500),
            tokio::task::spawn_blocking(move || {
                let _h = w.hold();
                w.submit(at(1, 1024)).unwrap()
            }),
        )
        .await
        .expect("drain blocked caller thread in fdatasync")
        .unwrap();
        drop(held);
        assert_eq!(Wal::durable(rx0).await.unwrap(), 0);
        assert_eq!(Wal::durable(rx1).await.unwrap(), 1);
    }
}

#[cfg(any(test, feature = "test-util"))]
impl Wal {
    /// `Log::wait_index`: the index files of the sealed segments are on disk (tests).
    pub fn wait_index(&self) {
        self.log.lock().wait_index().unwrap();
    }
}

/// The WAL's threads under shuttle (`--cfg shuttle`, ci.yml's `shuttle` job): random and PCT
/// schedules of appenders (`Wal::submit_as`, under write caching on the caller behind the gate),
/// some in hold scopes (`Wal::hold`, the WalGate model's `join_stash` and `queue_if_gated`),
/// the WAL thread (`writer`: group commit, rolls, retention), a retention caller (`Wal::seal`
/// and `Wal::drop_until`, which raise the gate, the drop's files then removed or recycled on the
/// caller; `Wal::sync`, whose fsync runs off the log's lock with the gate down) and a reader, on
/// the real log in a temporary directory. The protocol is `crates/models/src/wal.rs` (WalGate);
/// these are its invariants on the code: a writer's batches are logged in submit order
/// (InOrder), every batch is acknowledged once, at its own LSN (Complete), a reader finds every
/// record below the end it saw that no drop took, and what the drop left reads back as acked
/// past the rolls that reuse its recycled files.
#[cfg(all(test, shuttle))]
mod model_shuttle {
    use super::*;
    use crate::proto::LogId;
    use shuttle::future::block_on;

    /// parking_lot's API on shuttle's primitives (a poisoned lock fails the run anyway).
    pub mod sync {
        pub use shuttle::sync::{MutexGuard, mpsc};
        pub use shuttle::thread;

        #[derive(Debug, Default)]
        pub struct Mutex<T>(shuttle::sync::Mutex<T>);

        impl<T> Mutex<T> {
            pub fn new(t: T) -> Mutex<T> {
                Mutex(shuttle::sync::Mutex::new(t))
            }
            pub fn lock(&self) -> MutexGuard<'_, T> {
                self.0.lock().unwrap()
            }
            pub fn try_lock(&self) -> Option<MutexGuard<'_, T>> {
                self.0.try_lock().ok()
            }
        }
    }

    const WRITERS: u8 = 3;
    const BATCHES: u64 = 4;

    /// Writer `w`'s batch `seq`: its own tenant, its own bytes, 100 to 1700 of them (a
    /// segment's 4 KiB of room rolls every few, and a small batch fits where a large one rolled).
    fn batch(w: u8, seq: u64) -> Batch {
        let log = LogId {
            stream: format!("t{w}/s"),
            writer: format!("w{w}"),
            epoch: 1,
        };
        let p = vec![w * 16 + seq as u8; 100 + (w as usize * 7 + seq as usize * 13) % 5 * 400];
        Batch::parse(Batch::encode(&log, seq, &[(1, &p[..])]).unwrap()).unwrap()
    }

    fn run(caching: bool) {
        let dir = tempfile::tempdir().unwrap();
        let mut c = Config::new(dir.path());
        c.segment_size = 8 << 10;
        c.spares = 0;
        c.flush_delay_ms = if caching { 60_000 } else { 0 };
        let wal = Wal::open(c).unwrap();
        let appenders: Vec<_> = (0..WRITERS)
            .map(|w| {
                let wal = wal.clone();
                thread::spawn(move || {
                    // a writer log's batches in flight together, as a connection pipelines them;
                    // two writers' first ones in a frame (`Wal::hold`), which every submit
                    // meanwhile joins, whoever's
                    let mut h = (w < 2).then(|| wal.hold());
                    let mut acks = vec![];
                    for seq in 0..BATCHES {
                        acks.push(wal.submit(batch(w, seq)).unwrap());
                        if seq == 1 {
                            drop(h.take());
                        }
                    }
                    (acks.into_iter())
                        .map(|rx| block_on(Wal::durable(rx)).unwrap())
                        .collect::<Vec<Lsn>>()
                })
            })
            .collect();
        let retention = {
            let wal = wal.clone();
            thread::spawn(move || {
                block_on(wal.seal()).unwrap();
                // the drop's files go off the WAL thread (`DropFiles::finish`), as rolls take
                // the spares it recycles and appenders and the reader go on
                block_on(wal.drop_until(wal.reader.next_lsn())).unwrap();
                block_on(wal.sync()).unwrap();
            })
        };
        let reader = {
            let r = wal.reader.clone();
            thread::spawn(move || {
                for _ in 0..2 {
                    let end = r.next_lsn();
                    for lsn in r.first_lsn()..end {
                        let got = r.read(lsn).ok().flatten();
                        // (one the drop took since is gone, and only that)
                        assert!(
                            got.is_some() || lsn < r.first_lsn(),
                            "{lsn} below {end}: gone"
                        );
                    }
                }
            })
        };
        let lsns: Vec<Vec<Lsn>> = appenders.into_iter().map(|t| t.join().unwrap()).collect();
        retention.join().unwrap();
        reader.join().unwrap();
        let mut all: Vec<Lsn> = lsns.concat();
        all.sort_unstable();
        all.dedup();
        assert_eq!(
            all.len(),
            (WRITERS as u64 * BATCHES) as usize,
            "an LSN given twice"
        );
        for (w, lsns) in lsns.iter().enumerate() {
            assert!(lsns.is_sorted(), "writer {w} out of submit order: {lsns:?}");
            for (seq, &lsn) in lsns.iter().enumerate() {
                if lsn < wal.reader.first_lsn() {
                    continue; // dropped
                }
                let r = wal
                    .reader
                    .read(lsn)
                    .unwrap()
                    .expect("an acknowledged batch");
                assert_eq!(r.payload, batch(w as u8, seq as u64).bytes, "lsn {lsn}");
            }
        }
    }

    fn check(caching: bool) {
        let n = std::env::var("SHUTTLE_ITERATIONS").map_or(1000, |v| v.parse().unwrap());
        shuttle::check_random(move || run(caching), n);
        shuttle::check_pct(move || run(caching), n, 3);
    }

    #[test]
    fn under_write_caching_appenders_rolls_and_retention_keep_the_gate_s_invariants() {
        check(true);
    }

    #[test]
    fn through_the_wal_thread_appenders_and_retention_keep_the_group_commit_s_invariants() {
        check(false);
    }
}
