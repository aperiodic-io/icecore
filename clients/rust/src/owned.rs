//! Owned streams (Enterprise): one owner per stream gives its events dense sequence numbers,
//! and an owner that takes over fences the one it supersedes, which stops at its next batch.
//!
//! The owner runs on a node (complexity audit S5): `Owner` asks one node of the cluster for
//! each operation (`Kind::Owner`), and that node runs the owned protocol with the stream's
//! nodes for it (`icecore_node::owner`; crates/models/src/owner_rpc.rs). The node holds the
//! owner under its claim's epoch: one that restarted, or another node, holds none, and answers
//! `reclaim`: the caller takes over again (`Client::own`), which fences the old claim.

use crate::Error;
use crate::mesh::{MeshClient, NotSent};
use crate::proto::{
    Batch, Kind, LogId, OWNER, OwnerCode, OwnerReq, OwnerResp, Refused, decode_owner, encode_owner,
};
use anyhow::{Context, Result, bail};
use bytes::Bytes;
use std::sync::Arc;

pub use icecore_wire::owned::ControlEvent;
#[cfg(feature = "agents")]
pub use icecore_wire::owned::{ForkRefused, fork_event, fork_resume};

/// The longest `Owner::told` waits for the nodes to answer (the node waits it).
pub const TOLD_WAIT: std::time::Duration = std::time::Duration::from_millis(500);

/// The stream's owner, at one epoch, on the node `node` runs it.
pub struct Owner {
    mc: Arc<MeshClient>,
    node: usize,
    stream: String,
    epoch: u64,
    len: u64,
    ckpt: Option<u64>,
    /// An append's outcome is unknown: the owner takes no other until it takes over again.
    poisoned: bool,
}

/// The coordinator's answer to `req` (with `tail`, an append's batch), on node `node`: its
/// head and tail, or its refusal as an error (`Refused` for a node's refusal at a majority,
/// `ForkRefused` for a fork's).
async fn ask(
    mc: &MeshClient,
    node: usize,
    req: &OwnerReq,
    tail: &[u8],
) -> Result<(OwnerResp, Bytes)> {
    let body = encode_owner(req, tail);
    let f = match mc.call(node, Kind::Owner, body.clone()).await {
        // (its node down: the next that takes the dial holds no owner of the claim, and says
        // whether a newer claim fenced it, or to claim again; nothing is stored)
        Err(e) if e.downcast_ref::<NotSent>().is_some() => {
            let next = (node + 1) % mc.node_count();
            crate::rpc::RpcClient::answer(mc.once(next, Kind::Owner, body).await?.1)?
        }
        f => f?,
    };
    anyhow::ensure!(f.kind == Kind::Owner, "unexpected {:?}", f.kind);
    let (head, tail) = decode_owner(&f.body)?;
    Ok((refusal(head)?, tail))
}

/// `Client::own`: a takeover at the clock's epoch through node `start`. A claim no node
/// answered (its node gone mid-claim) is claimed again, newer: a newer claim fences whatever
/// the lost one did (crates/models/src/owner_rpc.rs, `Claim`); a node's answer is the answer.
pub(crate) async fn own(mc: Arc<MeshClient>, start: usize, stream: &str) -> Result<Owner> {
    let mut tries = mc.node_count();
    loop {
        let epoch = crate::clock::epoch_nanos();
        match Owner::takeover_(mc.clone(), start, stream, epoch).await {
            Err(e) if tries > 1 && !answered(&e) => tries -= 1,
            r => return r,
        }
    }
}

/// `e` is a node's answer (a refusal, or the coordinator's), not a request no node answered.
fn answered(e: &anyhow::Error) -> bool {
    e.downcast_ref::<Refused>().is_some() || e.downcast_ref::<OwnerAnswer>().is_some()
}

/// A coordinator's answer that is neither a node's refusal nor a fork's: `reclaim` (claim
/// again), `seq_mismatch` (the owner's next number, `at`), `unknown` (the outcome is not
/// known).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OwnerAnswer(pub OwnerCode, pub u64);

impl std::fmt::Display for OwnerAnswer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?} ({})", self.0, self.1)
    }
}

impl std::error::Error for OwnerAnswer {}

impl Owner {
    /// Takes the stream over at `epoch`, above every owner before it (a clock in nanoseconds
    /// is: `Client::own`), on the first node from `node` that takes the dial: a majority of
    /// the stream's nodes must promise, and hold the owner's log before it returns. Refused
    /// (`Refused::Fenced`) if a majority promised a newer owner, and `Refused::Deleted` if the
    /// stream is deleted below `epoch`.
    #[cfg(feature = "wire")]
    pub async fn takeover(mc: Arc<MeshClient>, stream: &str, epoch: u64) -> crate::Result<Owner> {
        let node =
            (xxhash_rust::xxh3::xxh3_64(stream.as_bytes()) % mc.node_count() as u64) as usize;
        Self::takeover_(mc, node, stream, epoch)
            .await
            .map_err(Error)
    }

    /// `takeover`, run by node `node` (the first from it that takes the dial): a test's,
    /// which picks the node it keeps up.
    #[cfg(feature = "wire")]
    #[doc(hidden)]
    pub async fn takeover_on(
        mc: Arc<MeshClient>,
        node: usize,
        stream: &str,
        epoch: u64,
    ) -> crate::Result<Owner> {
        Self::takeover_(mc, node, stream, epoch)
            .await
            .map_err(Error)
    }

    pub(crate) async fn takeover_(
        mc: Arc<MeshClient>,
        node: usize,
        stream: &str,
        epoch: u64,
    ) -> Result<Owner> {
        let req = OwnerReq::Claim {
            stream: stream.into(),
            epoch,
        };
        let (node, f) = mc.once(node, Kind::Owner, encode_owner(&req, &[])).await?;
        let f = crate::rpc::RpcClient::answer(f)?;
        anyhow::ensure!(f.kind == Kind::Owner, "unexpected {:?}", f.kind);
        let (head, _): (OwnerResp, Bytes) = decode_owner(&f.body)?;
        let (len, ckpt) = match refusal(head)? {
            OwnerResp::Claimed { len, ckpt, .. } => (len, ckpt),
            r => bail!("unexpected {r:?}"),
        };
        Ok(Owner {
            mc,
            node,
            stream: stream.into(),
            epoch,
            len,
            ckpt,
            poisoned: false,
        })
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Whether this owner still holds the stream, as its nodes answer a read that promises
    /// nothing: a majority answers, none promised a newer owner, and none deleted the stream
    /// above this owner. Asking writes nothing and fences no one.
    pub async fn current(&self) -> crate::Result<bool> {
        self.current_(false).await.map_err(Error)
    }

    async fn current_(&self, told: bool) -> Result<bool> {
        let req = OwnerReq::Current {
            stream: self.stream.clone(),
            epoch: self.epoch,
            told,
        };
        match ask(&self.mc, self.node, &req, &[]).await {
            Ok((OwnerResp::Current { owns }, _)) => Ok(owns),
            Ok((r, _)) => bail!("unexpected {r:?}"),
            // (a newer claim, or a delete above this owner: it holds the stream no more)
            Err(e) if e.downcast_ref::<Refused>().is_some() => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// The sequence number the next event takes: every one below it is acknowledged.
    pub fn len(&self) -> u64 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// An append's outcome is not known (it failed, or was dropped mid-flight): the owner
    /// appends nothing more, and its caller takes over again.
    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Appends `events` (time in µs, payload) at the next sequence numbers: the first of them
    /// once a majority of the stream's nodes hold the log through it. A refused append
    /// (`Refused`: a newer owner, a delete) stores nothing a reader will read. Any other
    /// failure (the node lost, an outcome it does not know) is an outcome not known: the owner
    /// takes no other append and its caller takes over again (a new `Owner`), and reads.
    pub async fn append(&mut self, events: &[(u64, &[u8])]) -> crate::Result<u64> {
        self.append_as(events, false, false).await.map_err(Error)
    }

    /// Appends a checkpoint (`ControlEvent::Checkpoint`) of `state` at time `time` (µs), as
    /// `append` does: once acknowledged it is the stream's latest, which a claim is handed
    /// (`read_checkpoint`), and retention keeps the stream from it. Its sequence number.
    pub async fn checkpoint(&mut self, time: u64, state: serde_json::Value) -> crate::Result<u64> {
        self.append_control(time, &ControlEvent::Checkpoint { state })
            .await
    }

    /// Appends a handoff (`ControlEvent::Handoff`) from this owner to `to`, with `note`, at
    /// time `time` (µs), as `append` does: advisory (decision 6), fencing no one; the next
    /// claim reads it (`last_handoff`) while it is the stream's last event. Its sequence
    /// number.
    pub async fn handoff(&mut self, time: u64, to: &str, note: &str) -> crate::Result<u64> {
        let e = ControlEvent::Handoff {
            from: self.epoch,
            to: to.into(),
            note: note.into(),
        };
        self.append_control(time, &e).await
    }

    /// Appends control event `e` at time `time` (µs), as `append` does; a checkpoint is then
    /// the stream's latest (`checkpoint`). Its sequence number.
    pub async fn append_control(&mut self, time: u64, e: &ControlEvent) -> crate::Result<u64> {
        let ckpt = matches!(e, ControlEvent::Checkpoint { .. });
        self.append_as(&[(time, &e.encode())], ckpt, false)
            .await
            .map_err(Error)
    }

    async fn append_as(&mut self, events: &[(u64, &[u8])], ckpt: bool, told: bool) -> Result<u64> {
        anyhow::ensure!(
            !self.poisoned,
            "an earlier append's outcome is unknown: take over again"
        );
        let log = LogId {
            stream: self.stream.clone(),
            writer: OWNER.into(),
            epoch: self.epoch,
        };
        let b = Batch::encode(&log, self.len, events)?;
        // (the number it expects: a batch sent again after a lost answer is stored there or
        // not at all, crates/models/src/owner_rpc.rs rule `expect_seq`)
        let req = OwnerReq::Append {
            stream: self.stream.clone(),
            epoch: self.epoch,
            expect: Some(self.len),
            ckpt,
            told,
        };
        // (until the outcome is known)
        self.poisoned = true;
        let seq = match ask(&self.mc, self.node, &req, &b).await {
            Ok((OwnerResp::Stored { seq }, _)) => seq,
            Ok((r, _)) => bail!("unexpected {r:?}"),
            // (a refusal stored nothing: the claim is over, its owner refused or gone)
            Err(e) => {
                let code = e.downcast_ref::<OwnerAnswer>().map(|a| a.0);
                let unknown = code.is_none_or(|c| c == OwnerCode::Unknown);
                self.poisoned = unknown && e.downcast_ref::<Refused>().is_none();
                return Err(e);
            }
        };
        (self.len, self.poisoned) = (seq + events.len() as u64, false);
        if ckpt {
            self.ckpt = Some(seq);
        }
        Ok(seq)
    }

    /// The stream's latest checkpoint the owner knows: its sequence number.
    pub fn checkpoint_seq(&self) -> Option<u64> {
        self.ckpt
    }

    async fn control(&self) -> Result<ControlParts> {
        let req = OwnerReq::Control {
            stream: self.stream.clone(),
            epoch: self.epoch,
        };
        match ask(&self.mc, self.node, &req, &[]).await? {
            (OwnerResp::Control { ckpt, handoff }, _) => Ok((ckpt, handoff)),
            (r, _) => bail!("unexpected {r:?}"),
        }
    }

    /// The stream's latest checkpoint the owner knows, read: (sequence number, its state).
    pub async fn read_checkpoint(&self) -> crate::Result<Option<(u64, serde_json::Value)>> {
        Ok(self.control().await.map_err(Error)?.0)
    }

    /// The stream's last event if it is a handoff and retention left it: (sequence number,
    /// from, to, note). A handoff followed by any event is no longer the last word.
    pub async fn last_handoff(&self) -> crate::Result<Option<(u64, u64, String, String)>> {
        Ok(self.control().await.map_err(Error)?.1)
    }

    /// The log's events from sequence number `from`, at most about `max_bytes` of them, as
    /// (sequence number, payload).
    pub async fn read(&self, from: u64, max_bytes: u32) -> crate::Result<Vec<(u64, Bytes)>> {
        self.read_(from, max_bytes).await.map_err(Error)
    }

    async fn read_(&self, from: u64, max_bytes: u32) -> Result<Vec<(u64, Bytes)>> {
        let req = OwnerReq::Read {
            stream: self.stream.clone(),
            epoch: self.epoch,
            from,
            max_bytes,
        };
        let tail = match ask(&self.mc, self.node, &req, &[]).await? {
            (OwnerResp::Events, tail) => tail,
            (r, _) => bail!("unexpected {r:?}"),
        };
        if tail.is_empty() {
            return Ok(vec![]);
        }
        let b = Batch::parse(tail).context("an owner's read")?;
        Ok((b.id.first_seq..)
            .zip(b.events().map(|e| e.payload))
            .collect())
    }

    /// Tells every node what the owner knows acknowledged, and waits for them to answer
    /// (best effort: `TOLD_WAIT` at most): once it returns, a reader of each node that
    /// answered reads through the owner's last append.
    pub async fn told(&self) {
        self.telling().await
    }

    /// `told`, as a future of its own that holds nothing of the owner: a caller that holds the
    /// owner behind a lock lets go of it before it waits.
    pub fn telling(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let (mc, node) = (self.mc.clone(), self.node);
        let req = OwnerReq::Current {
            stream: self.stream.clone(),
            epoch: self.epoch,
            told: true,
        };
        async move {
            let _ = ask(&mc, node, &req, &[]).await;
        }
    }
}

/// What `OwnerReq::Control` answers: the latest checkpoint, and the last event if a handoff.
type ControlParts = (
    Option<(u64, serde_json::Value)>,
    Option<(u64, u64, String, String)>,
);

/// `fork(A, at, B)` (the design notes, F2-0; the model is `crates/models/src/fork.rs`):
/// a node copies owned stream `from`'s first `at` events into owned stream `to`, then the fork
/// event (`fork_event`) at `at`, and holds `to`'s owner at `epoch`: returned, its own events
/// go on at `at + 1`; with the bytes it copied. Idempotent on (`from`, `at`, `to`): a retry
/// after a crash goes on from where the copy got to; one after the fork finished returns None,
/// and takes nothing over. A refused fork (`ForkRefused`) takes nothing over.
#[cfg(feature = "agents")]
pub async fn fork(
    client: &crate::Client,
    from: &str,
    at: u64,
    to: &str,
    epoch: u64,
) -> crate::Result<(Option<Owner>, u64)> {
    fork_on(client, client.preferred(to), from, at, to, epoch).await
}

/// `fork`, run by node `node` (the first from it that takes the dial): a test's, which picks
/// the node it kills or keeps.
#[cfg(feature = "agents")]
#[doc(hidden)]
pub async fn fork_on(
    client: &crate::Client,
    node: usize,
    from: &str,
    at: u64,
    to: &str,
    epoch: u64,
) -> crate::Result<(Option<Owner>, u64)> {
    fork_(client.mc.clone(), node, from, at, to, epoch)
        .await
        .map_err(Error)
}

#[cfg(feature = "agents")]
async fn fork_(
    mc: Arc<MeshClient>,
    start: usize,
    from: &str,
    at: u64,
    to: &str,
    epoch: u64,
) -> Result<(Option<Owner>, u64)> {
    let req = OwnerReq::Fork {
        from: from.into(),
        at,
        to: to.into(),
        epoch,
    };
    let (node, f) = mc.once(start, Kind::Owner, encode_owner(&req, &[])).await?;
    let f = crate::rpc::RpcClient::answer(f)?;
    anyhow::ensure!(f.kind == Kind::Owner, "unexpected {:?}", f.kind);
    let (head, _): (OwnerResp, Bytes) = decode_owner(&f.body)?;
    match refusal(head)? {
        OwnerResp::Forked { whole: true, .. } => Ok((None, 0)),
        OwnerResp::Forked { len, bytes, .. } => Ok((
            Some(Owner {
                mc,
                node,
                stream: to.into(),
                epoch,
                len,
                ckpt: None,
                poisoned: false,
            }),
            bytes,
        )),
        r => bail!("unexpected {r:?}"),
    }
}

/// A coordinator's answer, or its refusal as an error: `Refused` for a node's refusal at a
/// majority, `ForkRefused` for a fork's, `OwnerAnswer` for any other.
fn refusal(r: OwnerResp) -> Result<OwnerResp> {
    let OwnerResp::Refused { code, at, why } = r else {
        return Ok(r);
    };
    let e = match code {
        OwnerCode::Fenced => anyhow::Error::new(Refused::Fenced(at)),
        OwnerCode::Deleted => anyhow::Error::new(Refused::Deleted(at)),
        OwnerCode::Malformed => anyhow::Error::new(Refused::Malformed),
        #[cfg(feature = "agents")]
        OwnerCode::NotOwned => anyhow::Error::new(ForkRefused::NotOwned),
        #[cfg(feature = "agents")]
        OwnerCode::BeyondEnd => anyhow::Error::new(ForkRefused::BeyondEnd(at)),
        #[cfg(feature = "agents")]
        OwnerCode::Conflict => anyhow::Error::new(ForkRefused::Conflict),
        #[cfg(feature = "agents")]
        OwnerCode::Exists => anyhow::Error::new(ForkRefused::Exists),
        _ => anyhow::Error::new(OwnerAnswer(code, at)),
    };
    Err(e.context(why))
}

#[cfg(test)]
mod props {
    use super::*;
    use crate::proto::Frame;

    /// Why: a claim whose node went away before it answered (a restart, a connection
    /// closed) is claimed again, newer, through the node that answers; a node's refusal is
    /// the answer, never claimed past.
    #[tokio::test]
    async fn a_claim_no_node_answered_is_claimed_again_newer() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        let claims = Arc::new(AtomicUsize::new(0));
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        let seen = claims.clone();
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let seen = seen.clone();
                tokio::spawn(async move {
                    use tokio::io::AsyncWriteExt;
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        let head = match f.kind {
                            Kind::Hello => None,
                            _ => {
                                match (decode_owner(&f.body).unwrap().0, seen.fetch_add(1, SeqCst))
                                {
                                    // the first claim: the node goes away unanswering
                                    (_, 0) => return,
                                    (OwnerReq::Claim { epoch, stream }, _) if stream == "s" => {
                                        Some(OwnerResp::Claimed {
                                            epoch,
                                            len: 4,
                                            ckpt: None,
                                        })
                                    }
                                    _ => Some(OwnerResp::Refused {
                                        code: OwnerCode::Fenced,
                                        at: 9,
                                        why: "w".into(),
                                    }),
                                }
                            }
                        };
                        let out = match head {
                            None => Frame::new(
                                Kind::Ack,
                                f.req_id,
                                crate::proto::PEER_PROTOCOL.to_le_bytes().to_vec().into(),
                            ),
                            Some(h) => Frame::new(Kind::Owner, f.req_id, encode_owner(&h, &[])),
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
        let mc = MeshClient::new(
            vec![addr.parse().unwrap(), addr.parse().unwrap()],
            "t".into(),
        );
        let mc = mc.unwrap();
        let before = crate::clock::epoch_nanos();
        let o = own(mc.clone(), 0, "s").await.unwrap();
        assert_eq!(claims.load(SeqCst), 2, "claimed again after the lost claim");
        assert!(o.epoch > before && o.len == 4, "{} {}", o.epoch, o.len);
        let e = own(mc, 0, "t").await.err().expect("refused");
        assert_eq!(e.downcast_ref::<Refused>(), Some(&Refused::Fenced(9)));
        assert_eq!(claims.load(SeqCst), 3, "a refusal is not claimed past");
    }

    /// Why: the SDK says what the node that runs the owner answered: a refusal at a majority
    /// as `Refused`, a fork's as `ForkRefused`, any other as `OwnerAnswer` (whose words name
    /// its code); a claim, an append and a read given an answer of another request's kind
    /// are errors, never taken for their own.
    #[tokio::test]
    async fn an_owner_s_answers_read_as_the_node_says_them() {
        let refused = |code, at| OwnerResp::Refused {
            code,
            at,
            why: "w".into(),
        };
        let r = refusal(refused(OwnerCode::Malformed, 0)).unwrap_err();
        assert_eq!(r.downcast_ref::<Refused>(), Some(&Refused::Malformed));
        let r = refusal(refused(OwnerCode::SeqMismatch, 3)).unwrap_err();
        let a = *r.downcast_ref::<OwnerAnswer>().unwrap();
        assert_eq!(a, OwnerAnswer(OwnerCode::SeqMismatch, 3));
        assert_eq!(a.to_string(), "SeqMismatch (3)");
        // a node that answers every request with another's kind
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                tokio::spawn(async move {
                    use tokio::io::AsyncWriteExt;
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        let out = match f.kind {
                            Kind::Hello => Frame::new(
                                Kind::Ack,
                                f.req_id,
                                crate::proto::PEER_PROTOCOL.to_le_bytes().to_vec().into(),
                            ),
                            _ => {
                                let (req, _): (OwnerReq, Bytes) = decode_owner(&f.body).unwrap();
                                let head = match req {
                                    OwnerReq::Claim { epoch: 1, .. } => OwnerResp::Claimed {
                                        epoch: 1,
                                        len: 0,
                                        ckpt: None,
                                    },
                                    // (a second append: answered as a claim)
                                    OwnerReq::Append {
                                        expect: Some(1), ..
                                    } => OwnerResp::Claimed {
                                        epoch: 1,
                                        len: 1,
                                        ckpt: None,
                                    },
                                    _ => OwnerResp::Stored { seq: 0 },
                                };
                                Frame::new(Kind::Owner, f.req_id, encode_owner(&head, &[]))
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
        let mc = MeshClient::new(vec![addr.parse().unwrap()], "t".into()).unwrap();
        let mut o = Owner::takeover_(mc.clone(), 0, "s", 1).await.unwrap();
        assert!(o.current().await.is_err());
        assert!(o.read(0, 1).await.is_err());
        assert!(o.read_checkpoint().await.is_err());
        // (an append answered as stored where it was sent)
        assert_eq!(o.append(&[(0, b"x")]).await.unwrap(), 0);
        assert!(o.append(&[(0, b"y")]).await.is_err());
        assert!(Owner::takeover_(mc.clone(), 0, "s", 2).await.is_err());
        #[cfg(feature = "agents")]
        assert!(fork_(mc, 0, "a", 1, "b", 3).await.is_err());
    }
}
