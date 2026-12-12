//! An owned stream's owner on a node (complexity audit S5; crates/models/src/owner_rpc.rs,
//! `OwnerRpc`): an SDK asks any node (`Kind::Owner`, `OwnerReq`) and the node runs the owner
//! for it, one call an operation (`serve`, the model's `Serve`). The owner is the one the SDKs
//! ran (`Owner::takeover` is the owned protocol's `Promise` and `Own` actions, `Owner::append`
//! its `Append` and `Adopt`: crates/models/src/owned.rs, `OwnedStreams`; each node's side is
//! `owned::Copy`), moved here: it talks to each of the stream's nodes itself (`Mesh`), this
//! one among them.
//!
//! Its log is runs of (owner epoch, first sequence number): the log of the copy it took over,
//! cut where that copy held it, then its own epoch's. A batch is acknowledged once a majority
//! of the stream's nodes hold the log through it.

use crate::node::LocalNode;
use anyhow::{Context, Result, bail};
use bytes::Bytes;
use icecore_wire::client::NotSent;
use icecore_wire::owned::ControlEvent;
#[cfg(feature = "agents")]
use icecore_wire::owned::{ForkRefused, fork_event, resume_step};
use icecore_wire::proto::{
    Batch, Control, ControlResp, Kind, LogId, OWNER, OwnerCode, OwnerReq, OwnerResp, Refused,
    encode_owner,
};
use std::collections::HashMap;
use std::sync::{Arc, Weak};

/// The nodes an owner on this node asks (`Owner::takeover`'s, by index): every node of the
/// cluster as this one lists them, itself among them; a node that is not one of the stream's
/// refuses an owner's request (`Node::owned_control`), and is passed over.
pub struct Mesh {
    node: Weak<LocalNode>,
    ids: Vec<u32>,
}

impl Mesh {
    pub fn of(node: &Arc<LocalNode>) -> Arc<Mesh> {
        Arc::new(Mesh {
            node: Arc::downgrade(node),
            ids: node.members(),
        })
    }

    /// The node's count of its owners' catch-ups running (`Owners::catch_ups`).
    fn live(&self) -> Arc<std::sync::atomic::AtomicUsize> {
        self.node
            .upgrade()
            .map(|n| n.owners.live.clone())
            .unwrap_or_default()
    }

    fn node_count(&self) -> usize {
        self.ids.len()
    }

    /// Node `i`'s answer to `c`: this node's own, or a peer's (an error that is `NotSent`: it
    /// could not be dialled, and was sent nothing).
    async fn call(&self, i: usize, c: &Control) -> Result<icecore_wire::proto::Frame> {
        let node = self.node.upgrade().context("the node stopped")?;
        node.owner_call(self.ids[i], c.clone()).await
    }

    /// What a reader of this node reads (`c`, a read: of a stream it does not hold, one of
    /// the stream's nodes answers).
    #[cfg(feature = "agents")]
    async fn read(&self, c: &Control) -> Result<icecore_wire::proto::Frame> {
        let node = self.node.upgrade().context("the node stopped")?;
        node.owner_read(c.clone()).await
    }

    async fn control(&self, i: usize, c: &Control) -> Result<ControlResp> {
        let f = self.call(i, c).await?;
        anyhow::ensure!(
            f.kind == Kind::ControlResp,
            "{}",
            String::from_utf8_lossy(&f.body)
        );
        Ok(serde_json::from_slice(&f.body)?)
    }
}

/// A node's copy as it answered: its index, its runs, how far it holds them, its checkpoint.
#[derive(Clone, Debug)]
struct Copy {
    node: usize,
    log: Vec<(u64, u64)>,
    held: u64,
    ckpt: Option<u64>,
}

/// The stream's owner, at one epoch.
pub struct Owner {
    mc: Arc<Mesh>,
    stream: String,
    epoch: u64,
    log: Vec<(u64, u64)>,
    len: u64,
    /// The stream's nodes (indices of the client's), how far each holds the log, and how
    /// many make a majority of them.
    held: Vec<(usize, u64)>,
    need: usize,
    /// An append's outcome is unknown: the owner takes no other until it takes over again.
    poisoned: bool,
    /// How much of its log the owner knows acknowledged, which it tells the nodes with every
    /// request (`Control::Own`'s `acked`): they serve readers that far (F1-1, model rule
    /// `reads_committed`). Below `len` only while a takeover is not yet held by a majority.
    acked: u64,
    /// The stream's latest checkpoint the owner knows acknowledged (F1-4): the latest a copy
    /// handed it at its takeover, or its own (`checkpoint`), told with every request
    /// (`Control::Own`'s `ckpt`, model rule `ckpt_acked`); and the node that handed it, which
    /// keeps it (None: the owner's own, which every node of its log holds).
    ckpt: Option<u64>,
    ckpt_node: Option<usize>,
    /// How many tells this owner started (`tell`): a background catch-up stops once a newer
    /// one covers it.
    tells: Arc<std::sync::atomic::AtomicU64>,
    /// How many of its tells run in the background (`catch_ups`).
    live: Arc<std::sync::atomic::AtomicUsize>,
    /// A tell's copy of the owner: which of `tells` it is (0: the owner itself), and stops
    /// once a newer one, or the owner's drop, supersedes it (`superseded`).
    this: u64,
}

impl Drop for Owner {
    /// (the owner's background tells stop at their next request: none outlives it)
    fn drop(&mut self) {
        if self.this == 0 {
            self.tells.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

/// How many rounds a tell asks a node that did not take the log and the mark (`Owner::tell`):
/// about half a minute, with waits doubling to a second.
const TELL_TRIES: u32 = 36;

/// The longest `Owner::told` waits for the nodes to answer.
pub const TOLD_WAIT: std::time::Duration = std::time::Duration::from_millis(500);

/// The copy an owner takes over from: the one whose log is of the newest owner, then the one
/// that holds it furthest (model rule `stamp_epoch`: by the epoch of the log a copy took, not
/// by its last entry's writer). The log's epoch is that of its last run starting at or below
/// what the copy holds (rule `rank_held`): a copy that took a newer owner's runs and holds
/// less than their inherited prefix (a catch-up whose source went) ranks by the run it holds
/// to, never above an older copy holding an acknowledged entry. (A node of this release hands
/// a promise's runs cut there already; one before it, whole.)
fn best(copies: &[Copy]) -> Option<&Copy> {
    let rank = |c: &Copy| (c.log.iter().rev().find(|r| r.1 <= c.held)).map_or(0, |r| r.0);
    copies.iter().max_by_key(|c| (rank(c), c.held))
}

/// The node a tell's round `round` catches nodes up from (`Owner::tell`): the next, round by
/// round, of those `held` says hold the log through `len` (one that held it may have gone);
/// None if none does: a node never catches up from itself.
fn source(held: &[(usize, u64)], len: u64, round: usize) -> Option<usize> {
    let holders: Vec<usize> = (0..held.len()).filter(|&i| held[i].1 >= len).collect();
    holders.get(round % holders.len().max(1)).copied()
}

/// Whether a copy's runs are a log of the owner's: none, or the first from 0 (else `run_of`
/// finds no run below it). One that is not is passed over as malformed, never taken over.
fn from_zero(log: &[(u64, u64)]) -> bool {
    log.first().is_none_or(|r| r.1 == 0)
}

/// The owner's log: the copy's runs cut where it holds them, then `epoch`'s.
fn runs(c: &Copy, epoch: u64) -> Vec<(u64, u64)> {
    let mut log: Vec<_> = c.log.iter().copied().filter(|r| r.1 < c.held).collect();
    log.push((epoch, c.held));
    log
}

/// The epoch of the run that holds `seq`, and where that run ends.
fn run_of(log: &[(u64, u64)], seq: u64) -> (u64, u64) {
    let i = log
        .iter()
        .rposition(|r| r.1 <= seq)
        .expect("a log starts at 0");
    (log[i].0, log.get(i + 1).map_or(u64::MAX, |r| r.1))
}

/// The owner log that holds `seq`, and where a fetch of it from there ends: its run's end, and
/// no further than `len`, what the owner knows acknowledged (past it: an append that failed).
/// A seq below the log (one taken over from a copy of no runs starts where it held) is an
/// error: `run_of` has no run for it.
fn fetch_bound(log: &[(u64, u64)], len: u64, seq: u64) -> Result<(u64, u64)> {
    let start = log.first().map_or(0, |r| r.1);
    anyhow::ensure!(
        seq >= start,
        "{seq} is below the log, which starts at {start}"
    );
    let (epoch, end) = run_of(log, seq);
    Ok((epoch, end.min(len)))
}

/// An error that is a node's refusal at a majority, as `Refused` (`downcast_ref`).
fn refused(why: Vec<Refused>, got: usize, need: usize) -> anyhow::Error {
    let worst = why.iter().max_by_key(|r| match r {
        Refused::Deleted(e) => (2, *e),
        Refused::Fenced(e) => (1, *e),
        Refused::Malformed => (0, 0),
    });
    match worst {
        Some(r) => anyhow::Error::new(*r).context(format!("{got} of the {need} nodes needed")),
        None => anyhow::anyhow!("{got} of the {need} nodes needed answered"),
    }
}

/// An append fewer than `need` of the stream's `nodes` took: refused only when every node
/// refused it or was sent nothing (down: `NotSent`), and one refused, for then none holds it
/// and no takeover can keep it. A node that took it, or was sent it and did not answer, may
/// hold it, and a newer owner's takeover may take that copy as the best and acknowledge it:
/// the outcome is unknown (RefusedNotAcked, crates/models/src/owned.rs, rule `refuse_unheld`;
/// found by the Jepsen suite).
fn not_taken(
    why: Vec<Refused>,
    unsent: usize,
    nodes: usize,
    got: usize,
    need: usize,
) -> anyhow::Error {
    match !why.is_empty() && why.len() + unsent == nodes {
        true => refused(why, got, need),
        false => anyhow::anyhow!(
            "{got} of the {need} nodes needed took the log, {} of {nodes} refused it: outcome unknown",
            why.len()
        ),
    }
}

impl Owner {
    /// Takes the stream over at `epoch`, above every owner before it (a clock in nanoseconds
    /// is: `Client::own`). A majority of the stream's nodes must promise (model rule
    /// `majority_tail`): the owner takes the best of their copies, and makes a majority hold
    /// it as its own log before it returns. Refused (`Refused::Fenced`) if a majority promised
    /// a newer owner, and `Refused::Deleted` if the stream is deleted below `epoch`.
    pub async fn takeover(mc: Arc<Mesh>, stream: &str, epoch: u64) -> Result<Owner> {
        let promise = Control::Promise {
            stream: stream.into(),
            epoch,
        };
        let (nodes, answers) = ask_all(&mc, stream, &promise).await?;
        let need = nodes / 2 + 1;
        let mut copies = vec![];
        let mut why = vec![];
        for (node, a) in answers {
            match a {
                Some((log, _, None, _)) if !from_zero(&log) => why.push(Refused::Malformed),
                Some((log, held, None, ckpt)) => copies.push(Copy {
                    node,
                    log,
                    held,
                    ckpt,
                }),
                Some((_, _, Some(r), _)) => why.push(r),
                None => {}
            }
        }
        if copies.len() < need {
            return Err(refused(why, copies.len(), need));
        }
        let (mc_nodes, live) = (mc.node_count(), mc.live());
        let mut o = Owner {
            mc,
            stream: stream.into(),
            epoch,
            log: vec![],
            len: 0,
            // (every node: one down now takes the log when it is back)
            held: (0..mc_nodes).map(|n| (n, 0)).collect(),
            need,
            poisoned: false,
            acked: 0,
            ckpt: None,
            ckpt_node: None,
            tells: Default::default(),
            live,
            this: 0,
        };
        // the copy taken is now the owner's log: a majority takes it, with what it lacks of
        // it. A node that missed a delete hands over what the delete forgot, which the nodes
        // that have it refuse: the copies that name a log below the floor they refuse by are
        // passed over, and the best of the others taken (model rule `delete_refuses`)
        let mut floor = 0;
        loop {
            let live: Vec<Copy> = (copies.iter())
                .filter(|c| c.log.iter().all(|r| r.0 >= floor))
                .cloned()
                .collect();
            let empty = Copy {
                node: 0,
                log: vec![],
                held: 0,
                ckpt: None,
            };
            let b = best(&live).cloned().unwrap_or(empty);
            (o.log, o.len) = (runs(&b, epoch), b.held);
            // the latest checkpoint a copy handed over, and its node (the model's `Promise`:
            // a node's is acknowledged, so the owner's log holds it)
            let c = (live.iter())
                .filter(|c| c.ckpt.is_some_and(|k| k < o.len))
                .max_by_key(|c| c.ckpt);
            (o.ckpt, o.ckpt_node) = (c.and_then(|c| c.ckpt), c.map(|c| c.node));
            let (mut synced, mut deleted) = (0, floor);
            for i in 0..o.held.len() {
                match o.sync(i, b.node).await {
                    Ok(h) => synced += (h >= o.len) as usize,
                    Err(e) => {
                        if let Some(Refused::Deleted(f)) = e.downcast_ref::<Refused>() {
                            deleted = deleted.max(*f);
                        }
                    }
                }
            }
            if synced >= need {
                o.acked = o.len;
                o.tell();
                return Ok(o);
            }
            anyhow::ensure!(
                deleted > floor,
                "{synced} of the {need} nodes needed took the log"
            );
            floor = deleted;
        }
    }

    /// Whether this owner still holds the stream, as its nodes answer a read that promises
    /// nothing (`Control::Owned`, `Control::Floor`): a majority answers, none promised a newer
    /// owner, and none deleted the stream above this owner. Then no other owner appended and
    /// no delete took the log, and what this owner knows of the log is all of it. Asking
    /// writes nothing and fences no one (a reader may ask: `Need::Read`).
    pub async fn current(&self) -> Result<bool> {
        let owned = Control::Owned {
            stream: self.stream.clone(),
        };
        let floor = Control::Floor {
            stream: self.stream.clone(),
        };
        let asks = self.held.iter().map(|&(n, _)| {
            let (owned, floor) = (&owned, &floor);
            async move {
                let fence = match self.mc.control(n, owned).await {
                    Ok(ControlResp::Copy { fence, .. }) => fence,
                    _ => return None,
                };
                let deleted = self.mc.control(n, floor).await.ok()?.deleted()?;
                Some((fence, deleted))
            }
        });
        let said: Vec<(u64, u64)> = futures_lite(asks).await.into_iter().flatten().collect();
        anyhow::ensure!(
            said.len() >= self.need,
            "{} of the {} nodes needed answered",
            said.len(),
            self.need
        );
        // (deleted below `deleted`: an owner under it is deleted)
        Ok(said
            .iter()
            .all(|&(f, d)| f <= self.epoch && d <= self.epoch))
    }

    /// The sequence number the next event takes: every one below it is acknowledged.
    #[cfg(feature = "agents")]
    fn len(&self) -> u64 {
        self.len
    }

    /// The stream's latest checkpoint the owner knows, read: (sequence number, its state),
    /// from the node that handed it over at the takeover, which keeps it (retention takes
    /// no other node's checkpoint either, but one with none may have taken it), or for the
    /// owner's own from any node of its log.
    pub async fn read_checkpoint(&self) -> Result<Option<(u64, serde_json::Value)>> {
        let Some(k) = self.ckpt else {
            return Ok(None);
        };
        let got = match self.ckpt_node {
            Some(n) => self.read_from(n, k, 1).await?,
            None => self.read(k, 1).await?,
        };
        // (the first event read is `k`'s: `fetch_log` keeps the batch that holds it, no later)
        match got.first().and_then(|e| ControlEvent::parse(&e.1)) {
            Some(ControlEvent::Checkpoint { state }) => Ok(Some((k, state))),
            _ => bail!("no checkpoint at {k}"),
        }
    }

    /// The stream's last event if it is a handoff and retention left it: (sequence number,
    /// from, to, note). A handoff followed by any event is no longer the last word.
    pub async fn last_handoff(&self) -> Result<Option<(u64, u64, String, String)>> {
        let Some(last) = self.len.checked_sub(1) else {
            return Ok(None);
        };
        let node = (self.held.iter().find(|h| h.1 >= self.len)).context("no node holds the log")?;
        let (epoch, end) = fetch_bound(&self.log, self.len, last)?;
        let got = fetch_log(&self.mc, node.0, &self.stream, (epoch, last, end), 1, true).await?;
        let e = (got.iter())
            .flat_map(|b| (b.id.first_seq..).zip(b.events()))
            .find(|e| e.0 == last);
        Ok(match e.and_then(|e| ControlEvent::parse(&e.1.payload)) {
            Some(ControlEvent::Handoff { from, to, note }) => Some((last, from, to, note)),
            _ => None,
        })
    }

    /// Appends `events` (time in µs, payload) as `append` does.
    #[cfg(feature = "agents")]
    async fn append_as(&mut self, events: &[(u64, &[u8])], ckpt: bool) -> Result<u64> {
        let log = LogId {
            stream: self.stream.clone(),
            writer: OWNER.into(),
            epoch: self.epoch,
        };
        let b = Batch::encode(&log, self.len, events)?;
        self.append(&b, ckpt).await
    }

    /// Appends `b`, a batch of this owner's log at its next sequence number (`serve` checks
    /// it is), the first of its events once a majority of the stream's nodes hold the log
    /// through it; `ckpt`: it is a checkpoint (`ControlEvent::Checkpoint`), which once
    /// acknowledged is the stream's latest, told the nodes with the owner's next request
    /// (model rule `ckpt_acked`): each keeps the log from it (`keep_checkpoint`), and a claim
    /// is handed it (`read_checkpoint`). An append every node refused or could not be dialled
    /// for (a newer owner promised them, or the stream was deleted, or a copy was malformed;
    /// a node down) is refused (`Refused`) and stores nothing a reader will read. Any other
    /// failure, one node's refusal among them while another took the batch or was sent it and
    /// did not answer, is an outcome not known: the owner takes no other append, and its
    /// client claims again (crates/models/src/owner_rpc.rs, rule `unknown_not_refused`).
    pub async fn append(&mut self, b: &Bytes, ckpt: bool) -> Result<u64> {
        anyhow::ensure!(
            !self.poisoned,
            "an earlier append's outcome is unknown: take over again"
        );
        let seq = self.len;
        let end = Batch::parse(b.clone())?.end_seq();
        let own = self.own(Some(b.to_vec()), 0);
        // (until the outcome is known: an append dropped mid-flight may be on some nodes, and
        // other bytes at its number would be a second log of the epoch)
        self.poisoned = true;
        let answers = futures_lite(self.held.iter().map(|&(n, _)| self.ask(n, &own))).await;
        let (mut got, mut why, mut unsent) = (0, vec![], 0);
        for (i, a) in answers.into_iter().enumerate() {
            match a {
                Ok((_, held, None)) => {
                    self.held[i].1 = held;
                    got += (held >= end) as usize;
                }
                Ok((_, _, Some(r))) => why.push(r),
                Err(e) => unsent += e.downcast_ref::<NotSent>().is_some() as usize,
            }
        }
        // a node behind (down for a while) takes what it lacks from one that holds it
        if got < self.need {
            let from = self.held.iter().position(|h| h.1 >= end);
            for i in 0..self.held.len() {
                if let Some(f) = from.filter(|_| self.held[i].1 < end) {
                    let f = self.held[f].0;
                    got += self.sync(i, f).await.is_ok_and(|h| h >= end) as usize;
                }
            }
        }
        if got < self.need {
            return Err(not_taken(why, unsent, self.held.len(), got, self.need));
        }
        (self.len, self.poisoned) = (end, false);
        self.acked = end;
        if ckpt {
            (self.ckpt, self.ckpt_node) = (Some(seq), None);
        }
        self.tell();
        Ok(seq)
    }

    /// The log's events from sequence number `from`, at most about `max_bytes` of them, as
    /// (sequence number, payload): from a node that holds the log through its end.
    pub async fn read(&self, from: u64, max_bytes: u32) -> Result<Vec<(u64, Bytes)>> {
        let node = (self.held.iter().find(|h| h.1 >= self.len)).context("no node holds the log")?;
        self.read_from(node.0, from, max_bytes).await
    }

    /// `read`, from node `node`.
    async fn read_from(&self, node: usize, from: u64, max_bytes: u32) -> Result<Vec<(u64, Bytes)>> {
        let (mut out, mut bytes) = (vec![], 0u64);
        let mut seq = from;
        while seq < self.len {
            // (from the batch that holds `seq`: `from` may be inside one, and its events before
            // `from` are let go)
            let (epoch, end) = fetch_bound(&self.log, self.len, seq)?;
            let run = (epoch, seq, end);
            let got = fetch_log(&self.mc, node, &self.stream, run, max_bytes, true).await?;
            if got.is_empty() {
                bail!("node {node} holds nothing at {seq}");
            }
            for b in got {
                bytes += b.bytes.len() as u64;
                for (k, e) in b.events().enumerate() {
                    let at = b.id.first_seq + k as u64;
                    if at >= from {
                        out.push((at, e.payload));
                    }
                }
                seq = b.end_seq();
            }
            if bytes >= max_bytes as u64 {
                break;
            }
        }
        Ok(out)
    }

    /// Tells every node what the owner knows acknowledged, in the background: the next
    /// request carries it too, but an owner that goes idle would otherwise leave its last
    /// append unread.
    /// A node behind (it missed an append: down, or its request failed) is brought up too,
    /// from a node that holds the log (`sync`), and a node that does not answer is asked again,
    /// until each holds the log and the mark, refuses (a newer owner, a delete), a newer tell
    /// covers this one, or `TELL_TRIES` pass (model rule `catch_up_idle`: else nothing brings
    /// it up while the owner is idle, and its readers read short for good).
    /// Limitation: a node down past `TELL_TRIES` waits for the owner's next request.
    fn tell(&self) {
        use std::sync::atomic::Ordering::SeqCst;
        // (a copy of what the owner knows, to catch up from: it appends nothing of its own)
        let this = self.tells.fetch_add(1, SeqCst) + 1;
        let mut o = Owner {
            this,
            mc: self.mc.clone(),
            stream: self.stream.clone(),
            log: self.log.clone(),
            held: self.held.clone(),
            tells: self.tells.clone(),
            live: self.live.clone(),
            ckpt_node: self.ckpt_node,
            ..*self
        };
        o.live.fetch_add(1, SeqCst);
        tokio::spawn(async move {
            // (counted until it ends, however it ends)
            struct Live(Arc<std::sync::atomic::AtomicUsize>);
            impl Drop for Live {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, SeqCst);
                }
            }
            let _live = Live(o.live.clone());
            let mut left: Vec<usize> = (0..o.held.len()).collect();
            let mut wait = std::time::Duration::from_millis(50);
            let mut round = 0;
            while let Some(from) =
                source(&o.held, o.len, round).filter(|_| round < TELL_TRIES as usize)
            {
                round += 1;
                let mut behind = vec![];
                for i in left {
                    if o.superseded() {
                        return;
                    }
                    match o.sync(i, from).await {
                        Ok(h) if h >= o.len => {}
                        Err(e) if e.downcast_ref::<Refused>().is_some() => {}
                        _ => behind.push(i),
                    }
                }
                if behind.is_empty() {
                    return;
                }
                left = behind;
                tokio::time::sleep(wait).await;
                wait = (wait * 2).min(std::time::Duration::from_secs(1));
            }
        });
    }

    /// `told`, as a future of its own that holds nothing of the owner: a caller that holds the
    /// owner behind a lock lets go of it before it waits.
    pub fn telling(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let (mc, own) = (self.mc.clone(), self.own(None, 0));
        let nodes: Vec<usize> = self.held.iter().map(|h| h.0).collect();
        async move {
            let asked = futures_lite(nodes.iter().map(|&n| mc.control(n, &own)));
            let _ = tokio::time::timeout(TOLD_WAIT, asked).await;
        }
    }

    fn own(&self, batch: Option<Vec<u8>>, gone: u64) -> Control {
        Control::Own {
            stream: self.stream.clone(),
            epoch: self.epoch,
            log: self.log.clone(),
            batch,
            gone,
            acked: self.acked,
            ckpt: self.ckpt,
        }
    }

    async fn ask(
        &self,
        node: usize,
        c: &Control,
    ) -> Result<(Vec<(u64, u64)>, u64, Option<Refused>)> {
        match self.mc.control(node, c).await? {
            ControlResp::Copy {
                log, held, refused, ..
            } => Ok((log, held, refused)),
            r => bail!("unexpected {r:?}"),
        }
    }

    /// The batches of the log from `seq` that node `from` holds, up to their run's end and no
    /// further than the owner's length (`fetch_bound`).
    async fn fetch(&self, from: usize, seq: u64, max_bytes: u32) -> Result<Vec<Batch>> {
        let (epoch, end) = fetch_bound(&self.log, self.len, seq)?;
        fetch_log(
            &self.mc,
            from,
            &self.stream,
            (epoch, seq, end),
            max_bytes,
            false,
        )
        .await
    }

    /// A tell's copy that a newer tell, or the owner's drop, superseded (never the owner).
    fn superseded(&self) -> bool {
        self.this != 0 && self.tells.load(std::sync::atomic::Ordering::SeqCst) != self.this
    }

    /// Node `self.held[i]` takes the owner's log (model `Adopt`), and each batch it lacks of
    /// it, from node `from`: how far it then holds the log. A superseded tell's copy stops
    /// before its next fetch (review of an earlier change: else as many catch-ups of a node ran at once as
    /// appends came).
    async fn sync(&mut self, i: usize, from: usize) -> Result<u64> {
        let node = self.held[i].0;
        let (_, mut held, r) = self.ask(node, &self.own(None, 0)).await?;
        if let Some(r) = r {
            return Err(r.into());
        }
        while held < self.len {
            let got = self.fetch(from, held, 1 << 20).await?;
            // (nothing from `held` on: gone with its retention only if it still holds the log
            // past it; one that gave the stream up since answers a peer's fetch with nothing,
            // as it holds nothing, and is no source)
            if got.is_empty() {
                let (_, h, _) = self.ask(from, &self.own(None, 0)).await?;
                anyhow::ensure!(h >= self.len, "node {from} no longer holds the log");
            }
            // what node `from` lacks from `held` on (of the run, or up to the first batch it
            // has) went with its retention, as it holds the log past it: gone at the node
            // too (model `skip_trimmed`; else a node down while the others' retention ran is
            // never brought up)
            let first = got
                .first()
                .map_or(run_of(&self.log, held).1, |b| b.id.first_seq);
            // (each request with the end the node then holds the log to)
            let gone = first.min(self.len);
            let sends: Vec<(Control, u64)> = match first > held {
                true => vec![(self.own(None, gone), gone)],
                false => (got.iter())
                    .map(|b| (self.own(Some(b.bytes.to_vec()), 0), b.end_seq()))
                    .collect(),
            };
            for (c, end) in sends {
                // (one it holds past a gap: the append that found it behind sent it)
                if end <= held {
                    continue;
                }
                anyhow::ensure!(!self.superseded(), "a newer tell catches node {node} up");
                let (_, h, r) = self.ask(node, &c).await?;
                if let Some(r) = r {
                    return Err(r.into());
                }
                anyhow::ensure!(h >= end, "node {node} took nothing at {held}");
                held = h;
            }
        }
        self.held[i].1 = held;
        Ok(held)
    }
}

#[cfg(feature = "agents")]
/// The bytes of the batches a fork copies at most in one append (`Owner::append`'s frame
/// takes 16 MiB, in JSON numbers up to four bytes a byte).
const FORK_BATCH_BYTES: usize = 256 << 10;

#[cfg(feature = "agents")]
/// `fork(A, at, B)` (the design notes, F2-0; the model is `crates/models/src/fork.rs`,
/// `Forks`): copies owned stream `from`'s first `at` events into owned stream `to`, each at its
/// sequence number, then the fork event (`fork_event`) at `at`, and returns `to`'s owner, at
/// `epoch`: its own events go on at `at + 1`; and the bytes of the events it copied. Idempotent on
/// (`from`, `at`, `to`): a retry after a crash goes on from where the copy got to; one after
/// the fork finished returns None, and takes nothing over. A refused fork takes nothing over.
/// While it copies, readers of `to` read a prefix of the fork.
pub async fn fork(
    mc: &Arc<Mesh>,
    from: &str,
    at: u64,
    to: &str,
    epoch: u64,
) -> Result<(Option<Owner>, u64)> {
    // A owned, and held as far as `at` by a node: else refused before anything is read
    let (_, copies) = ask_all(
        mc,
        from,
        &Control::Owned {
            stream: from.into(),
        },
    )
    .await?;
    let copies: Vec<_> = copies.into_iter().filter_map(|c| c.1).collect();
    if !copies.iter().any(|c| !c.0.is_empty()) {
        return Err(ForkRefused::NotOwned.into());
    }
    let held = copies.iter().map(|c| c.1).max().unwrap_or(0);
    if at > held {
        return Err(ForkRefused::BeyondEnd(held).into());
    }
    let fork = fork_event(from, at);
    // Start(c): B as its readers read it, against A, before anything is claimed (rules
    // `check_prefix`, `committed_only`, `hide_superseded`: A's readers read committed events,
    // and no superseded owner's, F1-1)
    let (mut a, mut b) = (Seqs::new(mc, from), Seqs::new(mc, to));
    let beyond = |k| anyhow::Error::from(ForkRefused::BeyondEnd(k));
    let mut k = 0;
    while let Some(e) = b.next().await? {
        let x = match k < at {
            true => Some(a.next().await?.ok_or_else(|| beyond(k))?),
            false => None,
        };
        if resume_step(k, x.as_ref(), &e, &fork)? {
            return Ok((None, 0));
        }
        k += 1;
    }
    if b.plain {
        return Err(ForkRefused::Exists.into());
    }
    // what B's best copy holds past what its readers read (an owner's appends no reader was
    // told of yet: another owner's, or an attempt's that died): compared as well, before
    // anything is claimed
    // Limitation: a superseded owner's entry on that copy is compared too, and refuses a fork
    // its readers would take; the copies of a majority if that ever refuses one
    let (_, copies) = ask_all(mc, to, &Control::Owned { stream: to.into() }).await?;
    let copies: Vec<Copy> = (copies.into_iter())
        .filter_map(|(node, c)| {
            c.filter(|(log, ..)| from_zero(log))
                .map(|(log, held, _, ckpt)| Copy {
                    node,
                    log,
                    held,
                    ckpt,
                })
        })
        .collect();
    if let Some(c) = best(&copies).cloned() {
        while k < c.held {
            let (run, end) = run_of(&c.log, k);
            let got = fetch_log(mc, c.node, to, (run, k, end.min(c.held)), 1 << 20, false).await?;
            anyhow::ensure!(
                !got.is_empty(),
                "node {} holds nothing of {to} at {k}",
                c.node
            );
            for e in got.iter().flat_map(|b| b.events()) {
                let x = match k < at {
                    true => Some(a.next().await?.ok_or_else(|| beyond(k))?),
                    false => None,
                };
                if resume_step(k, x.as_ref(), &(e.event_time_us, e.payload), &fork)? {
                    return Ok((None, 0));
                }
                k += 1;
            }
        }
    }
    let mut o = Owner::takeover(mc.clone(), to, epoch).await?;
    let mut copied = 0;
    // B's owner holds what was compared, no more and no less: an append past the look (a
    // writer's, raced) is no fork's, and the next ask compares it
    anyhow::ensure!(o.len() == k, "{to} changed as it was compared: ask again");
    // Copy(c): A's events from B's length (rule `resume_len`), a batch an append, each
    // charged; fenced by a newer claim of B (rule `fence`)
    while k < at {
        let (mut batch, mut bytes) = (vec![], 0);
        while k + (batch.len() as u64) < at {
            let Some(e) = a.peek().await? else { break };
            if !batch.is_empty() && bytes + e.1.len() > FORK_BATCH_BYTES {
                break;
            }
            bytes += e.1.len();
            batch.push(a.next().await?.expect("peeked"));
        }
        if batch.is_empty() {
            return Err(beyond(k));
        }
        copied += bytes as u64;
        let events: Vec<(u64, &[u8])> = batch.iter().map(|e| (e.0, &e.1[..])).collect();
        o.append_as(&events, false).await?;
        k += batch.len() as u64;
    }
    // Finish(c): the fork event at `at` (rule `stop_at`)
    o.append_as(&[(icecore_wire::cursor::now_ms() * 1000, &fork)], false)
        .await?;
    Ok((Some(o), copied + fork.len() as u64))
}

#[cfg(feature = "agents")]
/// Bytes of an owned stream's events a reader holds ahead of the next sequence number (one
/// owner log read before the one before it) before it gives up.
/// Limitation: 64 MiB; read the logs in the order of the runs if a fork ever needs more.
const AHEAD_BYTES: usize = 64 << 20;

#[cfg(feature = "agents")]
/// An owned stream's events (time, payload) by sequence number from 0, as its readers read
/// them: a read at a time, never the stream. `plain`: it holds a writer's events too.
struct Seqs {
    mc: Arc<Mesh>,
    stream: String,
    cursor: icecore_wire::proto::WireCursor,
    next: u64,
    ahead: std::collections::BTreeMap<u64, (u64, Bytes)>,
    ahead_bytes: usize,
    done: bool,
    plain: bool,
}

#[cfg(feature = "agents")]
impl Seqs {
    fn new(mc: &Arc<Mesh>, stream: &str) -> Seqs {
        Seqs {
            mc: mc.clone(),
            stream: stream.into(),
            cursor: vec![],
            next: 0,
            ahead: Default::default(),
            ahead_bytes: 0,
            done: false,
            plain: false,
        }
    }

    /// The next event, None once the readers read no further.
    async fn peek(&mut self) -> Result<Option<&(u64, Bytes)>> {
        while !self.done && !self.ahead.contains_key(&self.next) {
            let batches = self.poll().await?;
            self.done = batches.is_empty();
            for b in batches {
                let log = &b.id.log;
                let end = b.end_seq();
                match self
                    .cursor
                    .iter_mut()
                    .find(|c| c.0 == log.writer && c.1 == log.epoch)
                {
                    Some(c) => c.2 = c.2.max(end),
                    None => self.cursor.push((log.writer.clone(), log.epoch, end)),
                }
                if log.writer != OWNER {
                    self.plain = true;
                    continue;
                }
                for (seq, e) in (b.id.first_seq..).zip(b.events()) {
                    if seq >= self.next {
                        self.ahead_bytes += e.payload.len();
                        self.ahead.insert(seq, (e.event_time_us, e.payload));
                    }
                }
            }
            anyhow::ensure!(
                self.ahead_bytes <= AHEAD_BYTES,
                "read {} bytes ahead of {}",
                self.ahead_bytes,
                self.next
            );
        }
        Ok(self.ahead.get(&self.next))
    }

    /// The stream's next batches past the cursor, as a reader of this node's door reads them
    /// (`Control::ReadCursor`: a stream it does not hold, from one of its nodes).
    async fn poll(&mut self) -> Result<Vec<Batch>> {
        let c = Control::ReadCursor {
            stream: self.stream.clone(),
            cursor: self.cursor.clone(),
            max_bytes: 1 << 20,
            times: false,
        };
        batches(&self.mc.read(&c).await?)
    }

    async fn next(&mut self) -> Result<Option<(u64, Bytes)>> {
        self.peek().await?;
        let e = self.ahead.remove(&self.next);
        if let Some(e) = &e {
            self.next += 1;
            self.ahead_bytes -= e.1.len();
        }
        Ok(e)
    }
}

/// The batches of owner log `epoch` of `stream` that node `from` holds from `seq`, below
/// `end` (`Control::FetchLog`: what a node holds, read or not).
async fn fetch_log(
    mc: &Mesh,
    from: usize,
    stream: &str,
    (epoch, seq, end): (u64, u64, u64),
    max_bytes: u32,
    holding: bool,
) -> Result<Vec<Batch>> {
    let c = Control::FetchLog {
        log: LogId {
            stream: stream.into(),
            writer: OWNER.into(),
            epoch,
        },
        from_seq: seq,
        max_bytes,
        times: false,
        // (the end of what `sync` takes what the node lacks below as gone)
        end: Some(end),
    };
    let mut out = vec![];
    for x in batches(&mc.call(from, &c).await?)? {
        // (the node answers from the batch that holds `seq`: kept if `holding`, else from the
        // first batch that starts at `seq` or past it)
        let from = match holding {
            true => x.end_seq() > seq,
            false => x.id.first_seq >= seq,
        };
        if from && x.end_seq() <= end {
            out.push(x);
        }
    }
    Ok(out)
}

/// A node's answer of batches (`Kind::Batches`: `u32` length, batch, each whole), or its
/// refusal in its own words.
fn batches(f: &icecore_wire::proto::Frame) -> Result<Vec<Batch>> {
    let body = &f.body;
    anyhow::ensure!(f.kind == Kind::Batches, "{}", String::from_utf8_lossy(body));
    let (mut out, mut at) = (vec![], 0);
    while at < body.len() {
        let n = body.get(at..at + 4).context("batches cut short")?;
        let n = u32::from_le_bytes(n.try_into().expect("4 bytes")) as usize;
        let end = (at + 4).checked_add(n).filter(|&e| e <= body.len());
        out.push(Batch::parse(
            body.slice(at + 4..end.context("batches cut short")?),
        )?);
        at = end.expect("checked");
    }
    Ok(out)
}

/// The stream's nodes the client reaches, each asked `c` at once: how many nodes the stream
/// has, and each one's copy as it answered (None: not one of the stream's, or no answer).
async fn ask_all(
    mc: &Mesh,
    stream: &str,
    c: &Control,
) -> Result<(
    usize,
    Vec<(
        usize,
        Option<(Vec<(u64, u64)>, u64, Option<Refused>, Option<u64>)>,
    )>,
)> {
    let ask_nodes = Control::Nodes {
        stream: stream.into(),
    };
    let mut nodes = None;
    for n in 0..mc.node_count() {
        if let Ok(ControlResp::Nodes { nodes: v, .. }) = mc.control(n, &ask_nodes).await {
            nodes = Some(v.len());
            break;
        }
    }
    let nodes = nodes.context("no node said which nodes the stream has")?;
    let asks = (0..mc.node_count()).map(|n| async move {
        match mc.control(n, c).await {
            Ok(ControlResp::Copy {
                log,
                held,
                refused,
                ckpt,
                ..
            }) => Ok((n, Some((log, held, refused, ckpt)))),
            // the request itself refused (a door's, a token's: the gateway serves no owner),
            // said as it is, not as a node that did not answer
            Err(e) if format!("{e:#}").contains("forbidden") => Err(e),
            _ => Ok((n, None)),
        }
    });
    let answers = futures_lite(asks)
        .await
        .into_iter()
        .collect::<Result<_>>()?;
    Ok((nodes, answers))
}

/// Every future at once, their outputs in order. Limitation: the SDK has no futures crate; a
/// join of tasks would need `'static` futures.
async fn futures_lite<F: std::future::Future>(fs: impl Iterator<Item = F>) -> Vec<F::Output> {
    let mut fs: Vec<_> = fs.map(Box::pin).collect();
    let mut out: Vec<Option<F::Output>> = fs.iter().map(|_| None).collect();
    std::future::poll_fn(|cx| {
        let mut done = true;
        for (f, o) in fs.iter_mut().zip(out.iter_mut()) {
            if o.is_none() {
                match f.as_mut().poll(cx) {
                    std::task::Poll::Ready(v) => *o = Some(v),
                    std::task::Poll::Pending => done = false,
                }
            }
        }
        if done {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    })
    .await;
    out.into_iter()
        .map(|o| o.expect("polled to the end"))
        .collect()
}

/// The owners this node runs (`Kind::Owner`), by stream: its newest claim's epoch here, and
/// its owner (None: it failed, or its outcome is unknown: its client claims again). A request
/// of another epoch is never served by it (crates/models/src/owner_rpc.rs, rule `epoch_key`):
/// of an older one it is `fenced`, else `reclaim` (rule `no_resume`, decision O2).
/// Limitation: `MOST` streams, the idle ones past it forgotten (their clients claim again); an
/// order by last use if claims churn at the limit.
pub struct Owners {
    held: parking_lot::Mutex<HashMap<(String, u64), Pen>>,
    /// How many of its owners' tells run in the background, catching nodes up (`Owner::tell`).
    live: Arc<std::sync::atomic::AtomicUsize>,
    /// Owners it holds at most before it forgets idle ones (`MOST`).
    most: usize,
    /// The streams a fork copies into on this node, each locked while it does: a fork asked
    /// again (its client gave up; the node goes on) waits for the one running.
    #[cfg(feature = "agents")]
    forks: parking_lot::Mutex<HashMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>>,
}

impl Default for Owners {
    fn default() -> Owners {
        Owners {
            held: Default::default(),
            live: Default::default(),
            most: MOST,
            #[cfg(feature = "agents")]
            forks: Default::default(),
        }
    }
}

/// An owner a request holds while it uses it.
type Pen = Arc<tokio::sync::Mutex<Owner>>;

/// Owners a node holds at most before it forgets idle ones.
const MOST: usize = 4096;

impl Owners {
    /// How many of this node's owners' tells run in the background, catching nodes up.
    pub fn catch_ups(&self) -> usize {
        self.live.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The owner of the claim of `stream` at `epoch`, if this node holds it (a superseded
    /// one too: it reads its log, and the nodes refuse its appends).
    fn get(&self, stream: &str, epoch: u64) -> Option<Pen> {
        self.held.lock().get(&(stream.into(), epoch)).cloned()
    }

    /// Holds `owner`, of the claim of `stream` at `epoch`; past `most`, the owners no request
    /// holds are forgotten (their clients claim again).
    fn claimed(&self, stream: &str, epoch: u64, owner: Owner) {
        let mut held = self.held.lock();
        if held.len() >= self.most {
            held.retain(|_, o| Arc::strong_count(o) > 1);
        }
        let pen = Arc::new(tokio::sync::Mutex::new(owner));
        held.insert((stream.into(), epoch), pen);
    }

    /// The owner of `stream` at `epoch` failed (refused, or its outcome unknown): its client
    /// claims again.
    fn failed(&self, stream: &str, epoch: u64) {
        self.held.lock().remove(&(stream.into(), epoch));
    }
}

/// The newest fence and delete floor of the stream's nodes (`Control::Owned`, `Control::Floor`),
/// if a majority of the nodes this one asks answers.
async fn newer_of(mc: &Mesh, stream: &str) -> Option<(u64, u64)> {
    let (owned, floor) = (
        Control::Owned {
            stream: stream.into(),
        },
        Control::Floor {
            stream: stream.into(),
        },
    );
    let asks = (0..mc.node_count()).map(|n| {
        let (owned, floor) = (&owned, &floor);
        async move {
            let fence = match mc.control(n, owned).await {
                Ok(ControlResp::Copy { fence, .. }) => fence,
                _ => return None,
            };
            Some((fence, mc.control(n, floor).await.ok()?.deleted()?))
        }
    });
    let said: Vec<(u64, u64)> = futures_lite(asks).await.into_iter().flatten().collect();
    (said.len() > mc.node_count() / 2).then(|| {
        let newest = |f: fn(&(u64, u64)) -> u64| said.iter().map(f).max().unwrap_or(0);
        (newest(|s| s.0), newest(|s| s.1))
    })
}

fn refusal(code: OwnerCode, at: u64, why: impl Into<String>) -> OwnerResp {
    OwnerResp::Refused {
        code,
        at,
        why: why.into(),
    }
}

/// What an owner's error `e` answers: a node's refusal at a majority (`Refused`) or a fork's
/// (`ForkRefused`) by its code; any other is an outcome not known.
fn answer_of(e: &anyhow::Error) -> OwnerResp {
    let why = format!("{e:#}");
    #[cfg(feature = "agents")]
    if let Some(f) = e.downcast_ref::<ForkRefused>() {
        return match f {
            ForkRefused::NotOwned => refusal(OwnerCode::NotOwned, 0, why),
            ForkRefused::BeyondEnd(len) => refusal(OwnerCode::BeyondEnd, *len, why),
            ForkRefused::Conflict => refusal(OwnerCode::Conflict, 0, why),
            ForkRefused::Exists => refusal(OwnerCode::Exists, 0, why),
        };
    }
    match e.downcast_ref::<Refused>() {
        Some(Refused::Fenced(f)) => refusal(OwnerCode::Fenced, *f, why),
        Some(Refused::Deleted(f)) => refusal(OwnerCode::Deleted, *f, why),
        Some(Refused::Malformed) => refusal(OwnerCode::Malformed, 0, why),
        None => refusal(OwnerCode::Unknown, 0, why),
    }
}

/// Answers an owned stream's request on this node (`Kind::Owner`; the model's `Serve`): its
/// owner's answer, then the tail (a read's batch). `tail`: an append's batch.
pub async fn serve(node: &Arc<LocalNode>, req: OwnerReq, tail: Bytes) -> Bytes {
    let (head, tail) = match serve_(node, req, tail).await {
        Ok(r) => r,
        Err(e) => (answer_of(&e), Bytes::new()),
    };
    encode_owner(&head, &tail)
}

async fn serve_(node: &Arc<LocalNode>, req: OwnerReq, tail: Bytes) -> Result<(OwnerResp, Bytes)> {
    let owners = &node.owners;
    let (stream, epoch) = match &req {
        OwnerReq::Claim { stream, epoch } => {
            let o = Owner::takeover(Mesh::of(node), stream, *epoch).await?;
            let (len, ckpt) = (o.len, o.ckpt);
            owners.claimed(stream, *epoch, o);
            let at = OwnerResp::Claimed {
                epoch: *epoch,
                len,
                ckpt,
            };
            return Ok((at, Bytes::new()));
        }
        #[cfg(feature = "agents")]
        OwnerReq::Fork {
            from,
            at,
            to,
            epoch,
        } => {
            let lock = {
                let mut forks = owners.forks.lock();
                forks.retain(|_, l| l.strong_count() > 0);
                let l = forks.get(to).and_then(std::sync::Weak::upgrade);
                l.unwrap_or_else(|| {
                    let l = Arc::new(tokio::sync::Mutex::new(()));
                    forks.insert(to.clone(), Arc::downgrade(&l));
                    l
                })
            };
            let _copying = lock.lock().await;
            let at = match fork(&Mesh::of(node), from, *at, to, *epoch).await? {
                (Some(o), bytes) => {
                    let len = o.len;
                    owners.claimed(to, *epoch, o);
                    OwnerResp::Forked {
                        whole: false,
                        epoch: *epoch,
                        len,
                        bytes,
                    }
                }
                (None, _) => OwnerResp::Forked {
                    whole: true,
                    epoch: 0,
                    len: at + 1,
                    bytes: 0,
                },
            };
            return Ok((at, Bytes::new()));
        }
        #[cfg(not(feature = "agents"))]
        OwnerReq::Fork { .. } => bail!("a fork is not in this build"),
        OwnerReq::Peer { .. } => bail!("a peer's request is a node's (`LocalNode::serve_write`)"),
        OwnerReq::Append { stream, epoch, .. }
        | OwnerReq::Read { stream, epoch, .. }
        | OwnerReq::Control { stream, epoch }
        | OwnerReq::Current { stream, epoch, .. } => (stream, *epoch),
    };
    // (held by none here: fenced if a node promised a newer owner, never served, rule
    // `no_resume`)
    let Some(pen) = owners.get(stream, epoch) else {
        let a = match newer_of(&Mesh::of(node), stream).await {
            Some((_, floor)) if floor > epoch => refusal(
                OwnerCode::Deleted,
                floor,
                "the stream is deleted above the claim",
            ),
            Some((fence, _)) if fence > epoch => refusal(
                OwnerCode::Fenced,
                fence,
                "a newer claim took the stream over",
            ),
            _ => refusal(
                OwnerCode::Reclaim,
                0,
                "this node holds no owner of the claim's epoch: claim again",
            ),
        };
        return Ok((a, Bytes::new()));
    };
    let mut o = pen.lock().await;
    match req {
        OwnerReq::Append {
            expect, ckpt, told, ..
        } => {
            if expect.is_some_and(|x| x != o.len) {
                let why = format!("the owner's next sequence number is {}", o.len);
                return Ok((refusal(OwnerCode::SeqMismatch, o.len, why), Bytes::new()));
            }
            // (the client's batch: of this owner's log at its next number, rule `expect_seq`)
            let b = Batch::parse(tail.clone())?;
            let log = &b.id.log;
            if log.stream != *stream
                || log.writer != OWNER
                || log.epoch != epoch
                || b.id.first_seq != o.len
            {
                let why = format!("not a batch of this owner's log at {}", o.len);
                return Ok((refusal(OwnerCode::Malformed, 0, why), Bytes::new()));
            }
            match o.append(&tail, ckpt).await {
                Ok(seq) => {
                    let telling = o.telling();
                    drop(o);
                    if told {
                        telling.await;
                    }
                    Ok((OwnerResp::Stored { seq }, Bytes::new()))
                }
                Err(e) => {
                    drop(o);
                    owners.failed(stream, epoch);
                    Err(e)
                }
            }
        }
        OwnerReq::Read {
            from, max_bytes, ..
        } => {
            let events = o.read(from, max_bytes).await?;
            let log = LogId {
                stream: stream.clone(),
                writer: OWNER.into(),
                epoch,
            };
            let tail = match events.first() {
                None => Bytes::new(),
                Some(e) => {
                    let ev: Vec<(u64, &[u8])> = events.iter().map(|e| (0, &e.1[..])).collect();
                    Batch::encode(&log, e.0, &ev)?
                }
            };
            Ok((OwnerResp::Events, tail))
        }
        OwnerReq::Current { told, .. } => {
            if told {
                o.telling().await;
            }
            Ok((
                OwnerResp::Current {
                    owns: o.current().await?,
                },
                Bytes::new(),
            ))
        }
        // (`Control`: a claim, a fork and a peer's are answered above)
        _ => {
            let ckpt = o.read_checkpoint().await?;
            let handoff = o.last_handoff().await?;
            Ok((OwnerResp::Control { ckpt, handoff }, Bytes::new()))
        }
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why (review of an earlier change): a tell catches a node up only from one that holds the log
        /// (from itself, it would take what it lacks as gone, and its readers skip acknowledged
        /// events), and a source gone mid-tell is not asked every round: its rounds go to each
        /// holder in turn, and with none it catches nothing up.
        #[test]
        fn a_tell_catches_up_from_each_holder_in_turn(held in prop::collection::vec(0u64..4, 0..5), len in 0u64..4) {
            let held: Vec<(usize, u64)> = held.into_iter().enumerate().collect();
            let holders: Vec<usize> = (0..held.len()).filter(|&i| held[i].1 >= len).collect();
            let picked: Vec<Option<usize>> = (0..holders.len().max(1)).map(|r| source(&held, len, r)).collect();
            if holders.is_empty() {
                prop_assert_eq!(picked, vec![None]);
            } else {
                prop_assert_eq!(picked, holders.into_iter().map(Some).collect::<Vec<_>>());
            }
        }
    }

    fn copy(node: usize, log: &[(u64, u64)], held: u64) -> Copy {
        Copy {
            node,
            log: log.to_vec(),
            held,
            ckpt: None,
        }
    }

    /// Why: figure 8 (the model's `MC_owned_last_entry_rank`): a copy that took a newer
    /// owner's log outranks one whose last entry is of a middle owner, whatever their
    /// lengths; between copies of one owner's log, the longer wins.
    #[test]
    fn the_best_copy_is_of_the_newest_owner_then_the_longest() {
        let a = copy(0, &[(1, 0), (3, 1)], 1);
        let b = copy(1, &[(2, 0)], 2);
        assert_eq!(best(&[a.clone(), b.clone()]).unwrap().node, 0);
        let c = copy(2, &[(1, 0), (3, 1)], 3);
        assert_eq!(best(&[a, b, c]).unwrap().node, 2);
    }

    /// Why: the model's `MC_owned_split_unheld_rank` (rule `rank_held`): a copy that took a
    /// newer owner's runs and holds less than their inherited prefix (a catch-up whose source
    /// went) ranks by the run it holds to, below an older copy holding an acknowledged entry
    /// of that prefix (as a node before this release hands it, its runs whole); once it holds
    /// to the newer run's start, it ranks by it.
    #[test]
    fn a_copy_short_of_its_newer_run_ranks_by_the_run_it_holds_to() {
        let short = copy(0, &[(1, 0), (2, 2)], 1);
        let older = copy(1, &[(1, 0)], 2);
        assert_eq!(best(&[short.clone(), older.clone()]).unwrap().node, 1);
        let filled = copy(2, &[(1, 0), (2, 2)], 2);
        assert_eq!(best(&[short, older, filled]).unwrap().node, 2);
    }

    /// Why: what the owner fetches of its log, to read it or to catch a node up, ends where
    /// the log is acknowledged (`len`): its own run has no end, and a batch past `len` is one
    /// an append that failed left on a node, which `read` returned as the log's (the Go
    /// owner's review). Older runs end where the next starts.
    #[test]
    fn a_fetch_ends_where_the_log_is_acknowledged() {
        let log = [(1, 0), (2, 4), (5, 6)];
        assert_eq!(fetch_bound(&log, 9, 7).unwrap(), (5, 9));
        assert_eq!(fetch_bound(&log, 9, 4).unwrap(), (2, 6));
        assert_eq!(fetch_bound(&log, 5, 4).unwrap(), (2, 5));
    }

    /// Why: the owner's log is the copy's as far as the copy holds it, then its own: a run
    /// past where the copy holds is a loser's, and would put its entries on the log.
    #[test]
    fn the_log_taken_is_cut_where_the_copy_holds_it() {
        assert_eq!(
            runs(&copy(0, &[(1, 0), (2, 4)], 3), 5),
            vec![(1, 0), (5, 3)]
        );
        assert_eq!(
            runs(&copy(0, &[(1, 0), (2, 4)], 6), 5),
            vec![(1, 0), (2, 4), (5, 6)]
        );
        assert_eq!(runs(&copy(0, &[], 0), 5), vec![(5, 0)]);
        assert_eq!(run_of(&[(1, 0), (2, 4), (5, 6)], 4), (2, 6));
        assert_eq!(run_of(&[(1, 0), (2, 4), (5, 6)], 9), (5, u64::MAX));
    }
}

/// The owner's answers on one node (a Community node, a majority of one), request by request.
#[cfg(test)]
mod props_serve {
    use super::*;
    use crate::node::{LocalNode, NodeConfig};
    use icecore_wire::proto::Frame;

    async fn node(d: &std::path::Path) -> Arc<LocalNode> {
        let mut c = NodeConfig::single(1, "a", d.into(), "tok".into());
        c.target_copies = 1;
        LocalNode::open(c).await.unwrap()
    }

    async fn ask(node: &Arc<LocalNode>, req: OwnerReq, tail: &[u8]) -> (OwnerResp, Bytes) {
        let body = serve(node, req, Bytes::copy_from_slice(tail)).await;
        icecore_wire::proto::decode_owner(&body).unwrap()
    }

    fn batch(stream: &str, epoch: u64, seq: u64, p: &[u8]) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: OWNER.into(),
            epoch,
        };
        Batch::encode(&log, seq, &[(seq, p)]).unwrap()
    }

    fn code(r: &OwnerResp) -> Option<(OwnerCode, u64)> {
        match r {
            OwnerResp::Refused { code, at, .. } => Some((*code, *at)),
            _ => None,
        }
    }

    /// Why: the node's owner is the SDKs' one call an operation (crates/models/src/
    /// owner_rpc.rs): an append is stored only at the number its client expects (rule
    /// `expect_seq`) and only as a batch of the claim's own log; a request of an epoch the node
    /// holds no owner of is answered `reclaim`, of an older one `fenced`, never served (rules
    /// `epoch_key`, `no_resume`); and what it stored reads back.
    #[tokio::test]
    async fn an_owner_on_a_node_answers_as_the_model_s_coordinator() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let s = "acme/s";
        let claim = |epoch| OwnerReq::Claim {
            stream: s.into(),
            epoch,
        };
        let append = |epoch, expect| OwnerReq::Append {
            stream: s.into(),
            epoch,
            expect,
            ckpt: false,
            told: true,
        };
        let (r, _) = ask(&n, claim(2), &[]).await;
        assert!(
            matches!(
                r,
                OwnerResp::Claimed {
                    epoch: 2,
                    len: 0,
                    ckpt: None
                }
            ),
            "{r:?}"
        );
        let (r, _) = ask(&n, append(2, Some(1)), &batch(s, 2, 0, b"x")).await;
        assert_eq!(code(&r), Some((OwnerCode::SeqMismatch, 0)));
        for bad in [
            batch(s, 1, 0, b"x"),
            batch(s, 2, 1, b"x"),
            batch("acme/t", 2, 0, b"x"),
        ] {
            let (r, _) = ask(&n, append(2, Some(0)), &bad).await;
            assert_eq!(code(&r).map(|c| c.0), Some(OwnerCode::Malformed), "{r:?}");
        }
        let (r, _) = ask(&n, append(2, Some(0)), &batch(s, 2, 0, b"x")).await;
        assert!(matches!(r, OwnerResp::Stored { seq: 0 }), "{r:?}");
        let read = OwnerReq::Read {
            stream: s.into(),
            epoch: 2,
            from: 0,
            max_bytes: 1 << 20,
        };
        let (r, tail) = ask(&n, read, &[]).await;
        assert!(matches!(r, OwnerResp::Events), "{r:?}");
        let b = Batch::parse(tail).unwrap();
        assert_eq!(
            b.events().map(|e| e.payload).collect::<Vec<_>>(),
            [Bytes::from("x")]
        );
        let ctl = OwnerReq::Control {
            stream: s.into(),
            epoch: 2,
        };
        let (r, _) = ask(&n, ctl, &[]).await;
        assert!(
            matches!(
                r,
                OwnerResp::Control {
                    ckpt: None,
                    handoff: None
                }
            ),
            "{r:?}"
        );
        let current = |epoch| OwnerReq::Current {
            stream: s.into(),
            epoch,
            told: true,
        };
        assert!(matches!(
            ask(&n, current(2), &[]).await.0,
            OwnerResp::Current { owns: true }
        ));
        // another epoch: none held below the node's fence is reclaimed, a newer claim fences
        let (r, _) = ask(&n, append(3, Some(1)), &batch(s, 3, 1, b"y")).await;
        assert_eq!(code(&r).map(|c| c.0), Some(OwnerCode::Reclaim), "{r:?}");
        assert!(matches!(
            ask(&n, claim(4), &[]).await.0,
            OwnerResp::Claimed { len: 1, .. }
        ));
        let (r, _) = ask(&n, append(2, Some(1)), &batch(s, 2, 1, b"z")).await;
        assert_eq!(code(&r), Some((OwnerCode::Fenced, 4)));
        // a claim below the fence is refused by the node itself, as a takeover is
        let (r, _) = ask(&n, claim(3), &[]).await;
        assert_eq!(code(&r).map(|c| c.0), Some(OwnerCode::Fenced), "{r:?}");
        // and a peer's request is a node's, never served as a client's
        let own = Control::Owned { stream: s.into() };
        let (r, _) = ask(&n, OwnerReq::Peer { own }, &[]).await;
        assert_eq!(code(&r).map(|c| c.0), Some(OwnerCode::Unknown), "{r:?}");
    }

    /// Why: a node holds owners for every stream claimed through it; past its bound it forgets
    /// the idle ones (their clients claim again: `reclaim`), never one a request holds.
    #[tokio::test]
    async fn past_its_bound_a_node_forgets_its_idle_owners_only() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let owners = Owners {
            most: 2,
            ..Owners::default()
        };
        let mesh = Mesh::of(&n);
        for (k, s) in ["a", "b", "c"].into_iter().enumerate() {
            let o = Owner::takeover(mesh.clone(), s, 1).await.unwrap();
            owners.claimed(s, 1, o);
            if k == 0 {
                // (a request holds "a")
                std::mem::forget(owners.get("a", 1).expect("a held"));
            }
        }
        assert!(owners.get("a", 1).is_some(), "a held by a request");
        assert!(owners.get("b", 1).is_none(), "b idle, forgotten");
        assert!(owners.get("c", 1).is_some());
        // a failed owner is let go of: its client claims again
        owners.failed("c", 1);
        assert!(owners.get("c", 1).is_none());
    }

    /// Why: an append stored at a majority returns its first sequence number; one every node
    /// refused or was sent nothing (down) is refused, its outcome known (rule
    /// `unknown_not_refused`): the down node counts with the refusals.
    #[tokio::test]
    async fn an_append_refused_by_the_nodes_up_is_refused() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        // nodes 0 and 1 are this node (one copy, answering twice), 2 is down
        let mc = Arc::new(Mesh {
            node: Arc::downgrade(&n),
            ids: vec![1, 1, 2],
        });
        let mut o = Owner::takeover(mc.clone(), "s", 1).await.unwrap();
        assert_eq!(o.append(&batch("s", 1, 0, b"x"), false).await.unwrap(), 0);
        assert_eq!(o.append(&batch("s", 1, 1, b"y"), false).await.unwrap(), 1);
        Owner::takeover(mc, "s", 2).await.unwrap();
        let e = o.append(&batch("s", 1, 2, b"z"), false).await.unwrap_err();
        assert_eq!(
            e.downcast_ref::<Refused>(),
            Some(&Refused::Fenced(2)),
            "{e:#}"
        );
        // the down node is caught up in the background, counted (it is tried for ~35 s)
        assert!(n.owners.catch_ups() > 0);
    }

    /// Why: a node asked for an owner it does not hold answers by the stream's newest fence
    /// and floor, but only those of a majority of the stream's nodes (`newer_of`): a minority
    /// may not have heard of a newer claim.
    #[tokio::test]
    async fn a_node_holding_no_owner_answers_by_a_majority_s_fence() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let mesh = |ids: Vec<u32>| Mesh {
            node: Arc::downgrade(&n),
            ids,
        };
        Owner::takeover(Arc::new(mesh(vec![1])), "s", 5)
            .await
            .unwrap();
        // two of three (this node twice) answer; one of three (two down) is no majority
        assert_eq!(newer_of(&mesh(vec![1, 1, 2]), "s").await, Some((5, 0)));
        assert_eq!(newer_of(&mesh(vec![1, 2, 3]), "s").await, None);
        assert_eq!(newer_of(&mesh(vec![1]), "s").await, Some((5, 0)));
        assert_eq!(n.members(), vec![1]);
        let d = tempfile::tempdir().unwrap();
        let c = NodeConfig::single(3, "a", d.path().into(), "tok".into());
        assert_eq!(LocalNode::open(c).await.unwrap().members(), vec![3]);
    }

    /// Why: the claim a node forgot (restarted, evicted) is answered `reclaim` while no newer
    /// claim fenced it, `fenced` once one did, `deleted` once the stream was deleted above
    /// it: the claim's own fence or floor is no newer one (rule `no_resume`).
    #[tokio::test]
    async fn a_forgotten_claim_is_reclaimed_fenced_or_deleted() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let s = "acme/s";
        let append = |epoch| OwnerReq::Append {
            stream: s.into(),
            epoch,
            expect: Some(0),
            ckpt: false,
            told: true,
        };
        let claim = OwnerReq::Claim {
            stream: s.into(),
            epoch: 4,
        };
        assert!(matches!(
            ask(&n, claim, &[]).await.0,
            OwnerResp::Claimed { .. }
        ));
        n.owners.failed(s, 4);
        let (r, _) = ask(&n, append(4), &batch(s, 4, 0, b"x")).await;
        assert_eq!(code(&r).map(|c| c.0), Some(OwnerCode::Reclaim), "{r:?}");
        let (r, _) = ask(&n, append(3), &batch(s, 3, 0, b"x")).await;
        assert_eq!(code(&r), Some((OwnerCode::Fenced, 4)), "{r:?}");
        let del = Control::DeleteOwned {
            stream: s.into(),
            epoch: 4,
        };
        n.owner_call(1, del).await.unwrap();
        let floor = match newer_of(&Mesh::of(&n), s).await {
            Some((_, floor)) => floor,
            None => panic!("no floor"),
        };
        assert!(floor > 0);
        let (r, _) = ask(&n, append(floor - 1), &batch(s, floor - 1, 0, b"x")).await;
        assert_eq!(code(&r), Some((OwnerCode::Deleted, floor)), "{r:?}");
        let (r, _) = ask(&n, append(floor), &batch(s, floor, 0, b"x")).await;
        assert_ne!(code(&r).map(|c| c.0), Some(OwnerCode::Deleted), "{r:?}");
    }

    /// Why: a client's fork through the node's door is answered as an owner's request: refused
    /// for a stream not owned where forks are built, and said not to be in a build without them.
    #[tokio::test]
    async fn a_fork_through_the_door_is_answered_by_the_build() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let req = OwnerReq::Fork {
            from: "a".into(),
            at: 0,
            to: "b".into(),
            epoch: 1,
        };
        let f = Frame::new(Kind::Owner, 1, encode_owner(&req, &[]));
        let f = n.handle(f, crate::node::Ident::Client).await.unwrap();
        assert_eq!(f.kind, Kind::Owner);
        let (r, _) = icecore_wire::proto::decode_owner(&f.body).unwrap();
        #[cfg(feature = "agents")]
        assert_eq!(code(&r), Some((OwnerCode::NotOwned, 0)), "{r:?}");
        #[cfg(not(feature = "agents"))]
        assert!(
            matches!(&r, OwnerResp::Refused { why, .. } if why.contains("not in this build")),
            "{r:?}"
        );
    }

    /// Why: a source that answers a catch-up's fetch with nothing because it no longer holds
    /// the log (it gave the stream up when a list moved it away; a peer's fetch is served what
    /// is here, not passed on) is no source: the node behind is not told the log is gone
    /// there (found under load: a node then said it held 18 of a log it held 3 of).
    #[tokio::test]
    async fn a_source_that_no_longer_holds_the_log_marks_nothing_gone() {
        let (d, e) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let n = node(d.path()).await;
        let mut o = Owner::takeover(Mesh::of(&n), "s", 1).await.unwrap();
        for k in 0..3 {
            o.append(&batch("s", 1, k, b"e"), false).await.unwrap();
        }
        // (the same owner, its log of 3 held, asking a node that holds none of it)
        let empty = node(e.path()).await;
        o.mc = Mesh::of(&empty);
        assert!(o.sync(0, 0).await.is_err());
        let (_, held, _) = o.ask(0, &o.own(None, 0)).await.unwrap();
        assert_eq!(held, 0, "nothing marked gone");
    }

    /// Why: a checkpoint appended is the stream's latest, read back with its state.
    #[tokio::test]
    async fn a_checkpoint_appended_reads_back() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let mut o = Owner::takeover(Mesh::of(&n), "s", 1).await.unwrap();
        assert_eq!(o.read_checkpoint().await.unwrap(), None);
        o.append(&batch("s", 1, 0, b"x"), false).await.unwrap();
        let state = serde_json::json!({"k": 1});
        let ev = ControlEvent::Checkpoint {
            state: state.clone(),
        }
        .encode();
        o.append(&batch("s", 1, 1, &ev), true).await.unwrap();
        assert_eq!(o.read_checkpoint().await.unwrap(), Some((1, state)));
    }

    /// Why: a fork's owner holds the events copied, a batch of at most `FORK_BATCH_BYTES`
    /// an append, then the fork event, stamped now, at `at`; the fork is charged the bytes
    /// it copied and its event's.
    #[cfg(feature = "agents")]
    #[tokio::test]
    async fn a_fork_copies_the_prefix_and_charges_its_bytes() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let mc = Mesh::of(&n);
        let mut a = Owner::takeover(mc.clone(), "a", 1).await.unwrap();
        let big = vec![7u8; FORK_BATCH_BYTES / 2 + 1];
        let events: Vec<(u64, Vec<u8>)> = (0..4).map(|i| (i + 1, big.clone())).collect();
        for (t, p) in &events {
            let s = a.len;
            assert_eq!(a.append_as(&[(*t, p)], false).await.unwrap(), s);
        }
        let at = 3;
        let before = icecore_wire::cursor::now_ms() * 1000;
        let (o, bytes) = fork(&mc, "a", at, "b", 1).await.unwrap();
        let o = o.expect("a fork's owner");
        let after = icecore_wire::cursor::now_ms() * 1000;
        let fe = icecore_wire::owned::fork_event("a", at);
        assert_eq!(bytes, 3 * big.len() as u64 + fe.len() as u64);
        assert_eq!(o.len(), at + 1);
        // (readers read the fork event once the owner has told the nodes it is acknowledged)
        let live = mc.live();
        while live.load(std::sync::atomic::Ordering::SeqCst) > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let mut b = Seqs::new(&mc, "b");
        for e in &events[..at as usize] {
            let g = b.next().await.unwrap().expect("a copied event");
            assert_eq!((g.0, &g.1[..]), (e.0, &e.1[..]));
        }
        let (t, p) = b.next().await.unwrap().expect("the fork event");
        assert_eq!(&p[..], &fe[..]);
        assert!((before..=after).contains(&t), "{before} <= {t} <= {after}");
        assert!(b.next().await.unwrap().is_none());
        // asked again, the fork is done: nothing more is taken over or charged
        assert!(matches!(
            fork(&mc, "a", at, "b", 2).await.unwrap(),
            (None, 0)
        ));
    }

    /// Why: a fork asked again of a node once it is whole is answered whole, its length the
    /// fork event's number plus one, nothing taken over.
    #[cfg(feature = "agents")]
    #[tokio::test]
    async fn a_fork_asked_again_once_whole_answers_whole() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let mut a = Owner::takeover(Mesh::of(&n), "a", 1).await.unwrap();
        for k in 0..3 {
            a.append(&batch("a", 1, k, b"e"), false).await.unwrap();
        }
        let f = |epoch| OwnerReq::Fork {
            from: "a".into(),
            at: 2,
            to: "b".into(),
            epoch,
        };
        let (r, _) = ask(&n, f(1), &[]).await;
        assert!(
            matches!(
                r,
                OwnerResp::Forked {
                    whole: false,
                    len: 3,
                    ..
                }
            ),
            "{r:?}"
        );
        while n.owners.catch_ups() > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let (r, _) = ask(&n, f(2), &[]).await;
        assert!(
            matches!(
                r,
                OwnerResp::Forked {
                    whole: true,
                    epoch: 0,
                    len: 3,
                    bytes: 0
                }
            ),
            "{r:?}"
        );
    }

    /// Why: a fork a client gave up on goes on at its node (a request is served whole), and a
    /// fork asked again meanwhile waits for it: it finds the fork copied, or copies what is
    /// left, and is never told the stream changed under it.
    #[cfg(feature = "agents")]
    #[tokio::test]
    async fn a_fork_asked_while_the_node_still_copies_it_waits_for_it() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let mut a = Owner::takeover(Mesh::of(&n), "a", 1).await.unwrap();
        let big = vec![7u8; FORK_BATCH_BYTES / 2 + 1];
        for k in 0..12 {
            a.append(&batch("a", 1, k, &big), false).await.unwrap();
        }
        for (k, wait) in [0u64, 1, 3, 10, 30].into_iter().enumerate() {
            let to = format!("b{k}");
            let f = |epoch| OwnerReq::Fork {
                from: "a".into(),
                at: 12,
                to: to.clone(),
                epoch,
            };
            let first = tokio::spawn({
                let (n, req) = (n.clone(), f(1));
                async move { ask(&n, req, &[]).await.0 }
            });
            tokio::time::sleep(std::time::Duration::from_millis(wait)).await;
            let (r, _) = ask(&n, f(2), &[]).await;
            assert!(
                matches!(r, OwnerResp::Forked { len: 13, .. }),
                "{wait} ms: {r:?}"
            );
            let r = first.await.unwrap();
            assert!(
                matches!(
                    r,
                    OwnerResp::Forked { len: 13, .. }
                        | OwnerResp::Refused {
                            code: OwnerCode::Fenced,
                            ..
                        }
                ),
                "{wait} ms, the first: {r:?}"
            );
        }
    }

    /// Why: a fork reads the stream as its readers do, every owner's log in order across
    /// claims (`Seqs`): each log's place in the cursor is its own.
    #[cfg(feature = "agents")]
    #[tokio::test]
    async fn a_fork_reads_every_claim_s_events_in_order() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let mc = Mesh::of(&n);
        for (epoch, k) in [(1, 0), (2, 2), (3, 4)] {
            let mut o = Owner::takeover(mc.clone(), "a", epoch).await.unwrap();
            for i in k..k + 2 {
                o.append(&batch("a", epoch, i, format!("{i}").as_bytes()), false)
                    .await
                    .unwrap();
            }
            // (readers read what the owner told the nodes acknowledged)
            o.telling().await;
        }
        while n.owners.catch_ups() > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let mut seqs = Seqs::new(&mc, "a");
        let mut got = vec![];
        while let Some(e) = seqs.next().await.unwrap() {
            got.push(String::from_utf8(e.1.to_vec()).unwrap());
        }
        assert_eq!(got, ["0", "1", "2", "3", "4", "5"]);
        assert!(!seqs.plain);
        // (each claim's log once in the cursor, at its end)
        let at = |e| (OWNER.to_string(), e, 2 * e);
        assert_eq!(seqs.cursor, [at(1), at(2), at(3)]);
    }
}

#[cfg(test)]
mod props_batches {
    use super::*;
    use icecore_wire::proto::Frame;
    use proptest::prelude::*;

    proptest! {
        /// Why: an owner reads a peer's batches (a fetch of its log, a fork's read): each whole
        /// with its length before it, and a body cut anywhere, or of another kind (the peer's
        /// refusal), is an error, never a panic or a batch read short.
        #[test]
        fn a_node_s_batches_read_back_and_a_cut_body_is_refused(
            n in 0usize..4, cut in any::<prop::sample::Index>(),
        ) {
            let log = LogId { stream: "s".into(), writer: OWNER.into(), epoch: 1 };
            let (mut body, mut want, mut ends) = (vec![], vec![], vec![0]);
            for k in 0..n as u64 {
                let b = Batch::encode(&log, k, &[(k, b"x")]).unwrap();
                body.extend_from_slice(&(b.len() as u32).to_le_bytes());
                body.extend_from_slice(&b);
                want.push(k);
                ends.push(body.len());
            }
            let f = |b: &[u8], kind| Frame::new(kind, 1, Bytes::copy_from_slice(b));
            let got = batches(&f(&body, Kind::Batches)).unwrap();
            prop_assert_eq!(got.iter().map(|b| b.id.first_seq).collect::<Vec<_>>(), want);
            // (cut at a batch's end: the whole ones before it; anywhere else: refused)
            let k = cut.index(body.len() + 1);
            let got = batches(&f(&body[..k], Kind::Batches));
            match ends.iter().position(|&e| e == k) {
                Some(i) => prop_assert_eq!(got.unwrap().len(), i),
                None => prop_assert!(got.is_err()),
            }
            // (a length that frames bytes that are no batch)
            prop_assert!(batches(&f(&[3, 0, 0, 0, 1, 2, 3], Kind::Batches)).is_err());
            let e = batches(&f(b"refused", Kind::Error)).unwrap_err();
            prop_assert!(e.to_string().contains("refused"));
        }
    }

    /// Why: what an owner's error answers its client: a node's refusal at a majority by its
    /// code (the SDKs say `Refused` of it), anything else an outcome not known.
    #[test]
    fn an_owner_s_error_answers_its_code() {
        let code = |e: anyhow::Error| match answer_of(&e) {
            OwnerResp::Refused { code, at, .. } => (code, at),
            r => panic!("{r:?}"),
        };
        assert_eq!(code(Refused::Fenced(4).into()), (OwnerCode::Fenced, 4));
        assert_eq!(code(Refused::Deleted(5).into()), (OwnerCode::Deleted, 5));
        assert_eq!(code(Refused::Malformed.into()), (OwnerCode::Malformed, 0));
        assert_eq!(code(anyhow::anyhow!("lost")), (OwnerCode::Unknown, 0));
    }

    /// Why: a coordinator's `Own` with its batch in binary is a node's request: from a client
    /// it is refused (it would write past the owner), and only a `Control::Own` is one.
    #[tokio::test]
    async fn an_owner_s_batch_to_a_peer_is_a_peer_s_alone() {
        let d = tempfile::tempdir().unwrap();
        let mut c = crate::node::NodeConfig::single(1, "a", d.path().into(), "tok".into());
        c.target_copies = 1;
        let n = LocalNode::open(c).await.unwrap();
        let own = Control::Own {
            stream: "s".into(),
            epoch: 1,
            log: vec![(1, 0)],
            batch: None,
            gone: 0,
            acked: 0,
            ckpt: None,
        };
        let frame = |own| Frame::new(Kind::Owner, 1, encode_owner(&OwnerReq::Peer { own }, b""));
        let peer = crate::node::Ident::Peer(2, 0);
        let e = n
            .handle(frame(own.clone()), crate::node::Ident::Client)
            .await
            .unwrap_err();
        assert!(e.to_string().contains("non-peer"), "{e:#}");
        let e = n.handle(frame(Control::Status), peer).await.unwrap_err();
        assert!(e.to_string().contains("Control::Own"), "{e:#}");
    }
}
