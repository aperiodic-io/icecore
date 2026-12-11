//! The peer pool: each peer's link, dialled as this node and kept while it holds.

use super::*;
// (tokio's clock: a paused or simulated runtime's, tests/sim.rs; the kernel's otherwise)
use std::future::Future;
use std::pin::Pin;
use std::task::{Context as Cx, Poll, ready};
use tokio::time::Instant;

pub(super) struct Peer {
    pub(super) cfg: PeerConfig,
    pub(super) addr: Addr,
    pub(super) link: parking_lot::Mutex<Option<Arc<RpcClient>>>,
    pub(super) connecting: tokio::sync::Mutex<()>,
    pub(super) down_until: parking_lot::Mutex<Option<Instant>>,
    /// Replicates to it, from sending to its durable reply.
    pub(super) replicate: Histogram,
    /// What repair fetched from it.
    pub(super) fetched_bytes: AtomicU64,
    /// Replicates waiting for its next `ReplicateMany` frame, and how many senders have a frame
    /// out (`replicate_to`, at most `replicate_frames_in_flight`).
    pub(super) waiting: parking_lot::Mutex<(Vec<Waiting>, usize)>,
    /// The peer protocol its last hello answer said (`dial`; 0: none yet): from 7, replicates
    /// carry their batches' accept times (`Kind::ReplicateTimed`).
    pub(super) speaks: std::sync::atomic::AtomicU32,
}

/// A replicate waiting for its frame: its batch, when it was accepted, and where its ack goes.
pub(super) type Waiting = (Bytes, u64, oneshot::Sender<Result<Ack>>);

impl Node {
    /// One batch's replicate to `p`, and its ack: in the next `ReplicateMany` frame to it, with
    /// every replicate waiting when that frame goes (crates/models/src/replicate_many.rs).
    pub(super) async fn replicate_to(
        self: &Arc<Self>,
        p: &Arc<Peer>,
        batch: &Bytes,
        accept: u64,
    ) -> Result<Ack> {
        let (tx, rx) = oneshot::channel();
        let held = self.local.wal.is_held();
        let (start, idle) = {
            let mut g = p.waiting.lock();
            g.0.push((batch.clone(), accept, tx));
            // (a sender more while the window has room: it takes what waits at once. While an
            // `AppendMany` frame is being polled under `wal.held`, none sends inline: a spawned
            // sender runs after the poll, so the frame's batches go as one `ReplicateTimed`
            // frame per peer, the ReplicateMany model's frames of whatever waits,
            // crates/models/src/replicate_many.rs)
            let room = g.1 < self.local.cfg.replicate_frames_in_flight.max(1);
            let idle = !held && g.1 == 0;
            g.1 += room as usize;
            (room, idle)
        };
        // with a frame out, a sender spawned: by the time it runs, what came meanwhile goes
        // in its frame (sent from each caller, one batch a frame held a slot of the window a
        // round trip, and 20,000 in flight acked 26-33% fewer records/s, an earlier change's review)
        if start && !idle {
            let (node, p) = (self.clone(), p.clone());
            tokio::spawn(async move { node.send_waiting(&p).await });
        } else if start {
            // nothing out: this caller is the sender, and its frame goes from here, now. A
            // spawned sender's would wait for every task the runtime queued before it, on one
            // thread the appends read meanwhile (+0.4 ms an ack). What waits after it
            // goes on from a task, as does the frame if this caller is dropped (`Inline`)
            let (node, q) = (self.clone(), p.clone());
            let frame = async move { node.send_frame(&q, &mut Vec::new()).await };
            let frame = Inline(Some(Box::pin(frame)), self.clone(), p.clone());
            frame.await;
            if !done(p) {
                let (node, p) = (self.clone(), p.clone());
                tokio::spawn(async move { node.send_waiting(&p).await });
            }
        }
        rx.await.context("the frame to the peer was dropped")?
    }

    /// Sends `p` what waits for it, a frame at a time, until nothing does: one of up to
    /// `replicate_frames_in_flight` senders, each with a frame out (the model's `window`).
    async fn send_waiting(&self, p: &Peer) {
        // (this sender's scratch vector: a frame's waiters, frame after frame)
        let mut group: Vec<Waiting> = Vec::new();
        while !done(p) {
            self.send_frame(p, &mut group).await;
        }
    }

    /// Sends `p` a frame of what waits for it, and each replicate of it its ack; nothing if
    /// another sender took it all first.
    async fn send_frame(&self, p: &Peer, group: &mut Vec<Waiting>) {
        {
            let mut g = p.waiting.lock();
            if g.0.is_empty() {
                return;
            }
            take_frame(
                &mut g.0,
                group,
                |(b, ..)| b.len() + 8,
                MAX_FRAME_BYTES - 1024,
                MAX_PARTS_PER_FRAME,
            );
        }
        // (with each batch's accept time to a peer of protocol 7, which logs it with it: the
        // Replicate model's frame either way)
        let _ = self.peer_client(p).await; // (what it speaks, once its link is up)
        let (kind, body) = match p.speaks.load(Ordering::Relaxed) >= TIMED_PROTOCOL {
            true => {
                let parts = group.iter().map(|(b, t, _)| (b, *t));
                (
                    Kind::ReplicateTimed,
                    encode_replicate_timed(self.local.cfg.id, parts),
                )
            }
            false => {
                let parts = group.iter().map(|(b, ..)| b);
                (
                    Kind::ReplicateMany,
                    encode_replicate_many(self.local.cfg.id, parts),
                )
            }
        };
        let mut answer = self.peer_call(p, kind, body).await;
        // (a peer replaced since by one of a version before 7 drops a kind it cannot read:
        // once its link says so, the frame again without times, an earlier change's second review)
        if answer.is_err() && kind == Kind::ReplicateTimed {
            let _ = self.peer_client(p).await;
            if p.speaks.load(Ordering::Relaxed) < TIMED_PROTOCOL {
                let parts = group.iter().map(|(b, ..)| b);
                let body = encode_replicate_many(self.local.cfg.id, parts);
                answer = self.peer_call(p, Kind::ReplicateMany, body).await;
            }
        }
        // ack i is batch i's, and an answer that is not one ack each fails them all (the
        // model's `ack_per_batch`): each is then retried alone by its client
        match answer.and_then(|f| decode_acks(f.body, group.len())) {
            Ok(acks) => {
                for ((.., tx), a) in group.drain(..).zip(acks) {
                    let _ = tx.send(Ok(a));
                }
            }
            Err(e) => {
                for (.., tx) in group.drain(..) {
                    let _ = tx.send(Err(anyhow!("{e:#}")));
                }
            }
        }
    }
}

/// Whether nothing waits for `p`: a sender that finds so gives its slot of the window back.
fn done(p: &Peer) -> bool {
    let mut g = p.waiting.lock();
    let empty = g.0.is_empty();
    g.1 -= empty as usize;
    empty
}

/// A frame its caller sends (`replicate_to`), with its slot of the window. Dropped before the
/// frame is answered (its caller's request given up), the frame goes on in a task, and then
/// what waits (`send_waiting`): the other replicates in it are answered, and the slot is never
/// lost with replicates waiting for it (the model's `hand_on_frame`). With no runtime to run
/// it, the frame is dropped, failing its replicates, and the slot given back.
struct Inline(Option<BoxFuture<'static, ()>>, Arc<Node>, Arc<Peer>);

impl Future for Inline {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Cx<'_>) -> Poll<()> {
        let f = self.0.as_mut().expect("polled after it was answered");
        ready!(f.as_mut().poll(cx));
        self.0 = None;
        Poll::Ready(())
    }
}

impl Drop for Inline {
    fn drop(&mut self) {
        let Some(frame) = self.0.take() else { return };
        let (node, p) = (self.1.clone(), self.2.clone());
        match tokio::runtime::Handle::try_current() {
            Ok(rt) => drop(rt.spawn(async move {
                frame.await;
                node.send_waiting(&p).await
            })),
            Err(_) => {
                drop(frame);
                p.waiting.lock().1 -= 1;
            }
        }
    }
}

/// Moves the front of `queue` into the empty `group`: as many as a frame of `max` bytes of
/// `u32 len | batch` holds, and `parts` at most, at least one, in order. Each keeps its buffer:
/// the queue's grown one stays the queue's, and a sender's scratch `group` is its own.
fn take_frame<T>(
    queue: &mut Vec<T>,
    group: &mut Vec<T>,
    len: impl Fn(&T) -> usize,
    max: usize,
    parts: usize,
) {
    let (mut n, mut bytes) = (1, 4 + len(&queue[0]));
    while n < queue.len().min(parts) && bytes + 4 + len(&queue[n]) <= max {
        bytes += 4 + len(&queue[n]);
        n += 1;
    }
    group.extend(queue.drain(..n));
}

impl Node {
    pub(super) async fn peer_client(&self, p: &Peer) -> Result<Arc<RpcClient>> {
        if let Some(c) = p.link.lock().as_ref()
            && !c.is_closed()
        {
            return Ok(c.clone());
        }
        let _g = p.connecting.lock().await;
        if let Some(c) = p.link.lock().as_ref()
            && !c.is_closed()
        {
            return Ok(c.clone());
        }
        if let Some(t) = *p.down_until.lock()
            && crate::clock::tokio_now() < t
        {
            bail!("peer {} marked down", p.cfg.id);
        }
        match self.dial(p).await.map(Arc::new) {
            Ok(c) => {
                *p.link.lock() = Some(c.clone());
                *p.down_until.lock() = None;
                Ok(c)
            }
            Err(e) => {
                // (said where it happens: a caller that does not say its error left a peer
                // marked down with no word of why)
                tracing::debug!("peer {} unreachable, marked down: {e:#}", p.cfg.id);
                *p.down_until.lock() = Some(crate::clock::tokio_now() + Duration::from_millis(250));
                Err(e)
            }
        }
    }

    /// A connection to the peer, as this node; refused if its hello answer says a peer protocol
    /// below this one's (`peer_protocol`).
    pub(super) async fn dial(&self, p: &Peer) -> Result<RpcClient> {
        let timeout = Duration::from_millis(self.local.cfg.rpc_timeout_ms);
        let c = crate::transport::connect(&p.addr, timeout).await?;
        let hello = Hello {
            token: self.local.peer_token().into(),
            node_id: Some(self.local.cfg.id),
            incarnation: Some(self.asker()),
            protocol: Some(PEER_PROTOCOL),
        };
        let hello = Bytes::from(serde_json::to_vec(&hello)?);
        let speaks = c.call(Kind::Hello, hello, timeout).await?;
        let speaks = peer_protocol(&speaks.body).with_context(|| format!("peer {}", p.cfg.id))?;
        p.speaks.store(speaks, Ordering::Relaxed);
        Ok(c)
    }

    /// The peer's answer as it sent it, its `Kind::Error` included (`forward`). Its deadline
    /// grows with the request's bytes, which must cross before the peer can answer, and not
    /// with the answer's: that size is not known before it comes (a read's `max_bytes` is a
    /// ceiling, most answers are far below it), and a frozen peer must be passed over within
    /// the client's own deadline, which counts only what it sends.
    pub(super) async fn peer_raw(&self, p: &Peer, kind: Kind, body: Bytes) -> Result<Frame> {
        self.peer_raw_within(p, kind, body, None).await
    }

    /// `peer_raw`, waiting `within` for the answer rather than `rpc_timeout_ms` (a command
    /// the control plane's leader answers once committed: `consensus::Wire::send`).
    pub(super) async fn peer_raw_within(
        &self,
        p: &Peer,
        kind: Kind,
        body: Bytes,
        within: Option<Duration>,
    ) -> Result<Frame> {
        let c = self.peer_client(p).await?;
        let base = within.unwrap_or(Duration::from_millis(self.local.cfg.rpc_timeout_ms));
        let t = crate::rpc::deadline(base, body.len());
        let heard = c.heard();
        let r = c.raw(kind, body, t).await;
        // closed, or nothing came over it for the whole timeout: it has stalled (a black hole,
        // a flow a middlebox lost: tests/sim.rs), and the kernel would keep it for minutes;
        // only if it is still the link (icecore-models `peer_link`, rules `same`, `guard`)
        if r.is_err() && (c.is_closed() || c.heard() == heard) {
            let mut g = p.link.lock();
            if g.as_ref().is_some_and(|x| Arc::ptr_eq(x, &c)) {
                *g = None;
            }
        }
        r
    }

    pub(super) async fn peer_call(&self, p: &Peer, kind: Kind, body: Bytes) -> Result<Frame> {
        RpcClient::answer(self.peer_raw(p, kind, body).await?)
    }

    pub(super) async fn peer_control(&self, p: &Peer, c: &Control) -> Result<Frame> {
        self.peer_call(p, Kind::Control, Bytes::from(serde_json::to_vec(c)?))
            .await
    }
}

/// `take_frame` against the frame cap and the queue's order (pocs an earlier change).
#[cfg(test)]
mod props_take_frame {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: a sender takes what waits for its peer a frame at a time. A frame past the cap
        /// is refused by the peer, failing every batch in it at each retry; a replicate taken
        /// out of order, or twice, or never, breaks the queue's promise to its waiter. Across
        /// arrivals and takes: every group is non-empty and within `max` bytes (a lone batch
        /// larger than it goes alone) and `parts` batches (a peer refuses more), holds as many
        /// as fit, leaves the rest queued in order, and the groups in turn are the arrivals in
        /// order, each once.
        #[test]
        fn frames_taken_from_a_queue_keep_its_order_and_the_cap_and_take_as_many_as_fit(
            steps in prop::collection::vec(
                (prop::collection::vec(0usize..300, 0..12), any::<bool>()),
                1..20,
            ),
            max in 1usize..1200,
            parts in 1usize..8,
        ) {
            let (mut queue, mut group, mut taken, mut next) = (vec![], vec![], vec![], 0usize);
            let size = |q: &[(usize, usize)]| q.iter().map(|x| 4 + x.1).sum::<usize>();
            for (arrivals, take) in steps {
                for len in arrivals {
                    queue.push((next, len));
                    next += 1;
                }
                if take && !queue.is_empty() {
                    let before = queue.clone();
                    take_frame(&mut queue, &mut group, |x: &(usize, usize)| x.1, max, parts);
                    prop_assert!(!group.is_empty() && group.len() <= parts);
                    prop_assert!(group.len() == 1 || size(&group) <= max, "{:?}", group);
                    if let Some(after) = before.get(group.len()).filter(|_| group.len() < parts) {
                        prop_assert!(size(&group) + 4 + after.1 > max, "room for {:?}", after);
                    }
                    prop_assert_eq!(&before[group.len()..], &queue[..]);
                    taken.append(&mut group);
                }
            }
            taken.append(&mut queue);
            prop_assert_eq!(taken.iter().map(|x| x.0).collect::<Vec<_>>(), (0..next).collect::<Vec<_>>());
        }
    }
}

#[cfg(test)]
#[cfg(feature = "enterprise")]
mod props {
    use super::*;
    use bytes::BytesMut;
    use std::sync::atomic::AtomicUsize;

    /// Why: a node's link to a peer carries every request to it. One the peer closed is
    /// dialled again by the next request, which then succeeds; one a request only timed out
    /// on while other answers came over it stays for the next (a dial is a handshake); one
    /// that brought nothing for a whole timeout has stalled and is dialled again (else the
    /// node is cut off from a peer it could reach: tests/sim.rs); and a peer that does not
    /// take the dial is left alone for a moment, each request told so at once instead of
    /// dialling again, and used again once it answers (a peer that answered nothing for
    /// minutes was dialled again at every pass after, and taken back at its first answer).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_peer_s_link_is_dialled_again_once_closed_or_silent_for_a_timeout_and_a_failed_dial_waits()
     {
        use crate::rpc::read_frame;
        use tokio::io::AsyncWriteExt;
        // a peer that answers every request but "silent", and closes the link after "bye"
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = l.local_addr().unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let serve = |l: tokio::net::TcpListener, n: Arc<AtomicUsize>| {
            tokio::spawn(async move {
                loop {
                    let (mut s, _) = l.accept().await.unwrap();
                    n.fetch_add(1, Ordering::Relaxed);
                    tokio::spawn(async move {
                        let mut buf = BytesMut::new();
                        while let Ok(Some(f)) = read_frame(&mut s, &mut buf).await {
                            if &f.body[..] != b"silent" {
                                let mut out = BytesMut::new();
                                // (a hello is answered with the protocol: one below it is refused)
                                let body = match f.kind {
                                    Kind::Hello => PEER_PROTOCOL.to_le_bytes().to_vec().into(),
                                    _ => Bytes::new(),
                                };
                                Frame::new(Kind::ControlResp, f.req_id, body).encode_into(&mut out);
                                s.write_all(&out).await.unwrap();
                            }
                            if &f.body[..] == b"bye" {
                                return;
                            }
                        }
                    });
                }
            })
        };
        let peer = serve(l, accepts.clone());
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.peers = vec![PeerConfig {
            id: 1,
            domain: "b".into(),
            addr: format!("tcp://{at}").parse().unwrap(),
        }];
        // (the timeout a silent link is dialled again after, and a dial's too: at 200 ms a
        // loaded runner's dial and hello over loopback ran past it, "connect to ... timed
        // out"; the test needs only a request that outlasts it, which "silent" does)
        (c.rpc_timeout_ms, c.segment_size) = (2_000, 1 << 20);
        let node = Node::open(c).await.unwrap();
        let p = node.members().peers[0].clone();
        let ask = |body: &'static [u8]| node.peer_raw(&p, Kind::Control, Bytes::from_static(body));
        let closed = || async {
            for _ in 0..500 {
                if p.link.lock().as_ref().is_some_and(|c| c.is_closed()) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("the peer's close is never seen");
        };
        ask(b"hi").await.unwrap();
        let (slow, ()) = tokio::join!(ask(b"silent"), async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            ask(b"hi").await.unwrap();
        });
        slow.unwrap_err();
        ask(b"hi").await.unwrap();
        let kept = "kept over a timeout while it answered";
        assert_eq!(accepts.load(Ordering::Relaxed), 1, "{kept}");
        ask(b"silent").await.unwrap_err();
        ask(b"hi").await.unwrap();
        let silent = "dialled again once silent for a timeout";
        assert_eq!(accepts.load(Ordering::Relaxed), 2, "{silent}");
        ask(b"bye").await.unwrap();
        closed().await;
        ask(b"hi").await.unwrap();
        assert_eq!(
            accepts.load(Ordering::Relaxed),
            3,
            "dialled again once closed"
        );
        // the peer goes: its dial fails, and the next request is not dialled
        ask(b"bye").await.unwrap();
        closed().await;
        peer.abort();
        let _ = peer.await;
        let e = ask(b"hi").await.unwrap_err();
        assert!(!format!("{e:#}").contains("marked down"), "{e:#}");
        let e = ask(b"hi").await.unwrap_err();
        assert!(format!("{e:#}").contains("marked down"), "{e:#}");
        // the peer back where it was: past the wait it is dialled, and used again
        let back = serve(
            tokio::net::TcpListener::bind(at).await.unwrap(),
            accepts.clone(),
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
        ask(b"hi").await.unwrap();
        ask(b"hi").await.unwrap();
        assert_eq!(
            accepts.load(Ordering::Relaxed),
            4,
            "taken back at its first answer"
        );
        back.abort();
    }

    /// Why: a request that fails on a link the peer closed clears that link, so the next
    /// request dials again; but only if it is still the link: one another request dialled in
    /// its place meanwhile is live, and clearing it would drop that request's connection.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_closed_link_is_cleared_after_its_failed_request_unless_another_replaced_it() {
        use crate::rpc::read_frame;
        use tokio::io::AsyncWriteExt;
        // a peer that answers every request but "drop", where it closes the link unanswered
        // once `go` is notified
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = l.local_addr().unwrap();
        let go = Arc::new(tokio::sync::Notify::new());
        let g = go.clone();
        let peer = tokio::spawn(async move {
            loop {
                let (mut s, _) = l.accept().await.unwrap();
                let g = g.clone();
                tokio::spawn(async move {
                    let mut buf = BytesMut::new();
                    while let Ok(Some(f)) = read_frame(&mut s, &mut buf).await {
                        if &f.body[..] == b"drop" {
                            g.notified().await;
                            return;
                        }
                        let mut out = BytesMut::new();
                        // (a hello is answered with the protocol: one below it is refused)
                        let body = match f.kind {
                            Kind::Hello => Bytes::copy_from_slice(&PEER_PROTOCOL.to_le_bytes()),
                            _ => Bytes::new(),
                        };
                        Frame::new(Kind::ControlResp, f.req_id, body).encode_into(&mut out);
                        s.write_all(&out).await.unwrap();
                    }
                });
            }
        });
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.peers = vec![PeerConfig {
            id: 1,
            domain: "b".into(),
            addr: format!("tcp://{at}").parse().unwrap(),
        }];
        (c.rpc_timeout_ms, c.segment_size) = (5_000, 1 << 20);
        let node = Node::open(c).await.unwrap();
        let p = node.members().peers[0].clone();
        let ask = |body: &'static [u8]| node.peer_raw(&p, Kind::Control, Bytes::from_static(body));
        let link = || p.link.lock().clone();
        // the request's own link closes under it: cleared
        ask(b"hi").await.unwrap();
        go.notify_one();
        ask(b"drop").await.unwrap_err();
        assert!(link().is_none(), "the closed link is cleared");
        // another link replaced it while the request waited: kept
        ask(b"hi").await.unwrap();
        let first = link().unwrap();
        let other = Arc::new(node.dial(&p).await.unwrap());
        let (r, ()) = tokio::join!(ask(b"drop"), async {
            *p.link.lock() = Some(other.clone());
            go.notify_one();
        });
        r.unwrap_err();
        assert!(first.is_closed());
        assert!(
            link().is_some_and(|x| Arc::ptr_eq(&x, &other)),
            "the new link is kept"
        );
        ask(b"hi").await.unwrap();
        // and so by a request passed on to the peer (`forward`), which keeps it too
        let first = link().unwrap();
        let other = Arc::new(node.dial(&p).await.unwrap());
        let pass = node.forward(
            "s",
            Kind::Control,
            Bytes::from_static(b"drop"),
            |_| false,
            false,
        );
        let (r, ()) = tokio::join!(pass, async {
            *p.link.lock() = Some(other.clone());
            go.notify_one();
        });
        let e = r.unwrap_err();
        assert!(
            format!("{e:#}").contains("node 1"),
            "sent to the peer: {e:#}"
        );
        assert!(first.is_closed());
        assert!(
            link().is_some_and(|x| Arc::ptr_eq(&x, &other)),
            "the new link is kept by forward"
        );
        ask(b"hi").await.unwrap();
        peer.abort();
    }
}

/// The origin's side of `Kind::ReplicateMany` (crates/models/src/replicate_many.rs), against a
/// scripted peer over TCP: its reference is that replicate i is answered by ack i of its frame.
#[cfg(test)]
#[cfg(feature = "enterprise")]
mod model_replicate_many {
    use super::*;
    use crate::rpc::read_frame;
    use bytes::BytesMut;
    use proptest::prelude::*;
    use std::collections::HashMap;
    use tokio::io::AsyncWriteExt;

    /// How the scripted peer answers each `ReplicateMany`.
    #[derive(Clone, Copy, Debug)]
    enum Fault {
        None,
        /// One ack fewer than the frame's batches.
        Short,
        /// It closes the link unanswered.
        Close,
    }

    /// The peer: it answers a hello with `protocol` (an empty body for 0), and a `ReplicateMany`, each of the first `hold` once `gate` gives it a permit, by `fault`
    /// with each batch's scripted status. It records each frame's kind and batch count.
    async fn peer(
        protocol: u32,
        fault: Fault,
        script: Arc<HashMap<u64, AckStatus>>,
        hold: usize,
        gate: Arc<tokio::sync::Semaphore>,
        seen: Arc<parking_lot::Mutex<Vec<(Kind, usize)>>>,
    ) -> std::net::SocketAddr {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = l.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (s, _) = l.accept().await.unwrap();
                let (mut r, w) = s.into_split();
                // (each frame in a task of its own, as a node serves them: a held one holds no other)
                let w = Arc::new(tokio::sync::Mutex::new(w));
                let (script, gate, seen) = (script.clone(), gate.clone(), seen.clone());
                tokio::spawn(async move {
                    let mut buf = BytesMut::new();
                    while let Ok(Some(f)) = read_frame(&mut r, &mut buf).await {
                        let (script, gate, seen, w) =
                            (script.clone(), gate.clone(), seen.clone(), w.clone());
                        tokio::spawn(async move {
                            let ack = |b: &Bytes, status| Ack {
                                status,
                                copies: 1,
                                nodes: 1 << 1,
                                crc: ack_crc(batch_ident(b)),
                            };
                            let body = match f.kind {
                                Kind::Hello if protocol == 0 => Bytes::new(),
                                Kind::Hello => Bytes::copy_from_slice(&protocol.to_le_bytes()),
                                // (a peer of protocol 7 is sent each batch's accept time)
                                Kind::ReplicateMany | Kind::ReplicateTimed => {
                                    let bs = match f.kind {
                                        Kind::ReplicateMany => {
                                            decode_replicate_many(f.body).unwrap().1
                                        }
                                        _ => (decode_replicate_timed(f.body).unwrap().1)
                                            .into_iter()
                                            .map(|(_, b)| b)
                                            .collect(),
                                    };
                                    let nth = {
                                        let mut g = seen.lock();
                                        g.push((f.kind, bs.len()));
                                        g.len()
                                    };
                                    if nth <= hold {
                                        gate.acquire().await.unwrap().forget();
                                    }
                                    let mut acks: Vec<Ack> = bs
                                        .iter()
                                        .map(|b| ack(b, script[&batch_ident(b)]))
                                        .collect();
                                    match fault {
                                        Fault::None => {}
                                        Fault::Short => _ = acks.pop(),
                                        Fault::Close => {
                                            let _ = w.lock().await.shutdown().await;
                                            return;
                                        }
                                    }
                                    encode_acks(&acks)
                                }
                                k => panic!("{k:?}"),
                            };
                            let mut out = BytesMut::new();
                            Frame::new(Kind::Ack, f.req_id, body).encode_into(&mut out);
                            let _ = w.lock().await.write_all(&out).await;
                        });
                    }
                });
            }
        });
        at
    }

    /// Why (an earlier change's second review): a peer replaced since its link last said protocol 7 by a node
    /// of 6 drops a `ReplicateTimed` frame, a kind it cannot read. The frame goes again without
    /// times once its new link says 6, and every replicate in it is answered, not failed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_frame_a_peer_replaced_by_an_older_one_cannot_read_goes_again_without_times() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = l.local_addr().unwrap();
        tokio::spawn(async move {
            for n in 0.. {
                let (s, _) = l.accept().await.unwrap();
                tokio::spawn(async move {
                    let (mut r, mut w) = s.into_split();
                    let mut buf = BytesMut::new();
                    while let Ok(Some(f)) = read_frame(&mut r, &mut buf).await {
                        let body = match f.kind {
                            Kind::Hello => {
                                Bytes::copy_from_slice(&(7 - (n > 0) as u32).to_le_bytes())
                            }
                            Kind::ReplicateMany => {
                                let (_, bs) = decode_replicate_many(f.body).unwrap();
                                let ack = |b: &Bytes| Ack {
                                    status: AckStatus::Ok,
                                    copies: 1,
                                    nodes: 1 << 1,
                                    crc: ack_crc(batch_ident(b)),
                                };
                                encode_acks(&bs.iter().map(ack).collect::<Vec<_>>())
                            }
                            _ => return, // (a kind it cannot read: its link goes)
                        };
                        let mut out = BytesMut::new();
                        Frame::new(Kind::Ack, f.req_id, body).encode_into(&mut out);
                        let _ = w.write_all(&out).await;
                    }
                });
            }
        });
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.peers = vec![PeerConfig {
            id: 1,
            domain: "b".into(),
            addr: format!("tcp://{at}").parse().unwrap(),
        }];
        (c.rpc_timeout_ms, c.segment_size) = (10_000, 1 << 20);
        let node = Node::open(c).await.unwrap();
        let p = node.members().peers[0].clone();
        node.peer_client(&p).await.unwrap();
        assert_eq!(p.speaks.load(Ordering::Relaxed), 7);
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(0, b"x")]).unwrap();
        let a = node.replicate_to(&p, &b, 5).await.unwrap();
        assert!(a.confirms(batch_ident(&b), 1), "{a:?}");
        assert_eq!(p.speaks.load(Ordering::Relaxed), 6);
    }

    /// Why: a node sends a peer `ReplicateMany` only once the peer's hello answer says it
    /// speaks it: a node of this release must say so (else every replicate goes alone), and
    /// the frame must reach a real node's serve arm and come back with its ack.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_of_this_release_says_its_protocol_to_a_peer_and_takes_its_frames() {
        let dir = tempfile::tempdir().unwrap();
        let socks: Vec<_> = (0..2)
            .map(|_| {
                let s = tokio::net::TcpSocket::new_v4().unwrap();
                s.set_reuseaddr(true).unwrap();
                s.bind("127.0.0.1:0".parse().unwrap()).unwrap();
                s
            })
            .collect();
        let addrs: Vec<_> = socks.iter().map(|s| s.local_addr().unwrap()).collect();
        let mut nodes = vec![];
        for i in 0..2u32 {
            let mut c = icecore_node::test_util::single(
                i,
                ["a", "b"][i as usize],
                dir.path().join(format!("n{i}")),
                "tok".into(),
            );
            c.listen_tcp = Some(addrs[i as usize]);
            let j = 1 - i;
            c.peers = vec![PeerConfig {
                id: j,
                domain: ["a", "b"][j as usize].into(),
                addr: format!("tcp://{}", addrs[j as usize]).parse().unwrap(),
            }];
            c.rpc_timeout_ms = 5000;
            let node = Node::open(c).await.unwrap();
            node.spawn_listeners().await.unwrap();
            nodes.push(node);
        }
        drop(socks);
        let p = nodes[0].members().peers[0].clone();
        nodes[0].peer_client(&p).await.unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(0, b"x")]).unwrap();
        let a = nodes[0].replicate_to(&p, &b, 0).await.unwrap();
        assert!(a.confirms(batch_ident(&b), 1), "{a:?}");
        let m = nodes[1].local.metrics();
        assert!(m.contains("icecore_replicate_frames_total 1\n"), "{m}");
    }

    /// Why: a peer whose hello says a peer protocol below this one's (none: a release before
    /// frames of replicates, which no release kept since is) closes the link on a frame of
    /// replicates. The link to it is refused at the hello, naming the protocol it said and the
    /// one this node speaks, before anything is sent on it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_peer_whose_hello_says_an_older_protocol_is_refused_naming_it() {
        for old in 0..OLDEST_PEER_PROTOCOL {
            let (gate, seen) = (Arc::new(tokio::sync::Semaphore::new(0)), Arc::default());
            let at = peer(old, Fault::None, Arc::default(), 0, gate, Arc::clone(&seen)).await;
            let d = tempfile::tempdir().unwrap();
            let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
            c.peers = vec![PeerConfig {
                id: 1,
                domain: "b".into(),
                addr: format!("tcp://{at}").parse().unwrap(),
            }];
            let node = Node::open(c).await.unwrap();
            let p = node.members().peers[0].clone();
            let e = format!("{:#}", node.peer_client(&p).await.err().unwrap());
            assert!(
                e.contains(&format!("peer protocol {old}"))
                    && e.contains(&format!("speaks {PEER_PROTOCOL}")),
                "{e}"
            );
            assert!(seen.lock().is_empty(), "{old}: sent {:?}", seen.lock());
        }
    }

    /// Why: a peer answers a frame after its group commit, so with one frame out at a time every
    /// replicate that arrives meanwhile waits a commit, and under many appends in flight that
    /// is the peer link's whole rate (write caching 12% slower, ack p99 11 -> 14 ms). Up to
    /// `replicate_frames_in_flight` frames go unanswered; one more waits for an answer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn up_to_replicate_frames_in_flight_frames_go_unanswered_and_no_more() {
        for k in [1usize, 2, 3] {
            let batches: Vec<Bytes> = (0..=k)
                .map(|i| {
                    let log = LogId {
                        stream: format!("s{i}"),
                        writer: "w".into(),
                        epoch: 1,
                    };
                    Batch::encode(&log, 0, &[(0, b"x")]).unwrap()
                })
                .collect();
            let script = batches
                .iter()
                .map(|b| (batch_ident(b), AckStatus::Ok))
                .collect();
            let (gate, seen) = (Arc::new(tokio::sync::Semaphore::new(0)), Arc::default());
            let at = peer(
                PEER_PROTOCOL,
                Fault::None,
                Arc::new(script),
                k + 1,
                gate.clone(),
                Arc::clone(&seen),
            )
            .await;
            let d = tempfile::tempdir().unwrap();
            let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
            c.peers = vec![PeerConfig {
                id: 1,
                domain: "b".into(),
                addr: format!("tcp://{at}").parse().unwrap(),
            }];
            (c.rpc_timeout_ms, c.replicate_frames_in_flight) = (10_000, k);
            let node = Node::open(c).await.unwrap();
            let p = node.members().peers[0].clone();
            node.peer_client(&p).await.unwrap();
            let frames = || seen.lock().len();
            let mut calls = vec![];
            // one replicate at a time, each in a frame of its own while the window has room
            for (i, b) in batches.iter().enumerate() {
                let (node, p, b) = (node.clone(), p.clone(), b.clone());
                calls.push(tokio::spawn(
                    async move { node.replicate_to(&p, &b, 0).await },
                ));
                if i < k {
                    let t = crate::clock::now();
                    while frames() < i + 1 {
                        assert!(
                            crate::clock::now() - t < Duration::from_secs(5),
                            "k {k}: frame {} not sent",
                            i + 1
                        );
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                }
            }
            // the window is full: the last waits for an answer
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!((frames(), p.waiting.lock().0.len()), (k, 1), "k {k}");
            gate.add_permits(k + 1);
            for call in calls {
                assert!(call.await.unwrap().unwrap().is_success(), "k {k}");
            }
            assert_eq!(frames(), k + 1, "k {k}");
        }
    }

    /// A node of one peer at `at`, `window` frames unanswered to it, with its link up, and
    /// its data directory.
    async fn node_of(
        at: std::net::SocketAddr,
        window: usize,
    ) -> (Arc<Node>, Arc<Peer>, tempfile::TempDir) {
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.peers = vec![PeerConfig {
            id: 1,
            domain: "b".into(),
            addr: format!("tcp://{at}").parse().unwrap(),
        }];
        (c.rpc_timeout_ms, c.replicate_frames_in_flight) = (10_000, window);
        let node = Node::open(c).await.unwrap();
        let p = node.members().peers[0].clone();
        node.peer_client(&p).await.unwrap();
        (node, p, d)
    }

    fn batch(i: usize) -> Bytes {
        let log = LogId {
            stream: format!("s{i}"),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, 0, &[(0, b"x")]).unwrap()
    }

    /// Why: a replicate that finds room in the window is taken into a frame and sent
    /// from its caller, not left waiting for a task spawned to send it. On one thread (the
    /// node's default runtime) a spawned sender ran once every task queued before it had,
    /// then the link's writer once every task queued meanwhile had too: two waits behind the
    /// appends being served where a replicate before `ReplicateMany` (bf77755) had one, and
    /// bench/compare under write caching acked 14% fewer records/s. Here tasks queued before
    /// the replicate look, when they run, whether it still waits to be taken into a frame.
    #[test]
    fn a_replicate_with_room_in_the_window_goes_from_its_caller_not_a_task_queued_behind() {
        const K: usize = 3;
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let b = batch(0);
            let script = Arc::new(HashMap::from([(batch_ident(&b), AckStatus::Ok)]));
            let gate = Arc::new(tokio::sync::Semaphore::new(0));
            let at = peer(PEER_PROTOCOL, Fault::None, script, 0, gate, Arc::default()).await;
            let (node, p, _d) = node_of(at, 4).await;
            let waited: Arc<parking_lot::Mutex<Vec<bool>>> = Arc::default();
            for _ in 0..K {
                let (waited, p) = (waited.clone(), p.clone());
                tokio::spawn(async move { waited.lock().push(!p.waiting.lock().0.is_empty()) });
            }
            let a = node.replicate_to(&p, &b, 0).await.unwrap();
            assert!(a.confirms(batch_ident(&b), 1), "{a:?}");
            assert_eq!(
                *waited.lock(),
                [false; K],
                "it waited behind the queued tasks"
            );
        });
    }

    /// Why (an earlier change's review): a replicate goes from its caller only while nothing is out to
    /// its peer. With a frame out, one that finds room in the window queues for a spawned
    /// sender, as before an earlier change's fix, and those that come meanwhile go in its frame: sent
    /// inline, each would hold a slot of the window for a round trip with one batch in it,
    /// and bench/compare at 20,000 in flight acked 26-33% fewer records/s than main.
    #[test]
    fn with_a_frame_out_the_replicates_that_come_go_together_not_each_from_its_caller() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let batches: Vec<Bytes> = (0..4).map(batch).collect();
            let script = batches.iter().map(|b| (batch_ident(b), AckStatus::Ok));
            let (gate, seen) = (Arc::new(tokio::sync::Semaphore::new(0)), Arc::default());
            let script = Arc::new(script.collect());
            let at = peer(
                PEER_PROTOCOL,
                Fault::None,
                script,
                1,
                gate.clone(),
                Arc::clone(&seen),
            );
            let (node, p, _d) = node_of(at.await, 2).await;
            let call = |b: &Bytes| {
                let (node, p, b) = (node.clone(), p.clone(), b.clone());
                tokio::spawn(async move { node.replicate_to(&p, &b, 0).await })
            };
            let mut calls = vec![call(&batches[0])];
            while seen.lock().is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            // the first frame is out (held by the peer); three come, one after another
            calls.extend(batches[1..].iter().map(call));
            gate.add_permits(1);
            for c in calls {
                assert!(c.await.unwrap().unwrap().is_success());
            }
            let frames: Vec<usize> = seen.lock().iter().map(|f| f.1).collect();
            assert_eq!(frames, [1, 3]);
        });
    }

    /// Why: an `AppendMany` frame polls all of its batches under `wal.held(...)`. Sending the
    /// first batch inline (and spawning more senders up to `replicate_frames_in_flight`) splits
    /// one client frame into many tiny `ReplicateTimed` frames; deferring to one spawned sender
    /// while held sends the whole frame together.
    #[test]
    fn under_a_wal_hold_a_frame_of_replicates_goes_as_one_replicate_frame() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let batches: Vec<Bytes> = (0..4).map(batch).collect();
            let script = batches.iter().map(|b| (batch_ident(b), AckStatus::Ok));
            let (gate, seen) = (Arc::new(tokio::sync::Semaphore::new(0)), Arc::default());
            let script = Arc::new(script.collect());
            let at = peer(
                PEER_PROTOCOL,
                Fault::None,
                script,
                0,
                gate.clone(),
                Arc::clone(&seen),
            );
            let (node, p, _d) = node_of(at.await, 4).await;
            let futs = batches.iter().map(|b| node.replicate_to(&p, b, 0));
            let acks = node.local.wal.held(futures::future::join_all(futs)).await;
            for a in acks {
                assert!(a.unwrap().is_success());
            }
            let frames: Vec<usize> = seen.lock().iter().map(|f| f.1).collect();
            assert_eq!(frames, [4]);
        });
    }

    /// Why: a hold coalesces one frame's replicates; it must not take the window from other
    /// frames. Capped at one frame out per peer while held, 128 producers' `AppendMany` frames
    /// each waited a round trip for the one before: the perf gate's write-caching rate fell
    /// to 0.77 of main's pair by pair (an earlier change's first ready run).
    #[test]
    fn a_held_frame_goes_while_another_frame_is_out() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let batches: Vec<Bytes> = (0..4).map(batch).collect();
            let script = batches.iter().map(|b| (batch_ident(b), AckStatus::Ok));
            let (gate, seen) = (Arc::new(tokio::sync::Semaphore::new(0)), Arc::default());
            let script = Arc::new(script.collect());
            let at = peer(
                PEER_PROTOCOL,
                Fault::None,
                script,
                2,
                gate.clone(),
                Arc::clone(&seen),
            );
            let (node, p, _d) = node_of(at.await, 4).await;
            let frame = |bs: &[Bytes]| {
                let (node, p, bs) = (node.clone(), p.clone(), bs.to_vec());
                tokio::spawn(async move {
                    let futs = bs.iter().map(|b| node.replicate_to(&p, b, 0));
                    node.local.wal.held(futures::future::join_all(futs)).await
                })
            };
            let a = frame(&batches[..2]);
            while seen.lock().is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            // the first frame is out (held by the peer): the second goes too, a frame of its own
            let b = frame(&batches[2..]);
            for _ in 0..2000 {
                if seen.lock().len() == 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let frames: Vec<usize> = seen.lock().iter().map(|f| f.1).collect();
            gate.add_permits(2);
            for acks in [a.await.unwrap(), b.await.unwrap()] {
                assert!(acks.into_iter().all(|a| a.unwrap().is_success()));
            }
            assert_eq!(frames, [2, 2]);
        });
    }

    /// Why: a caller that sends its own frame can be dropped while the frame is out (its
    /// append given up). The frame goes on in a task (`Inline`), so the replicates of other
    /// appends in it (on a multi-thread runtime one can join it between its sender's push and
    /// take: the queue here holds one as such a race leaves it) are answered, not failed with
    /// the caller (crates/models/src/replicate_many.rs, `hand_on_frame`), and its slot of the
    /// window is given back once nothing waits.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_caller_dropped_with_its_frame_out_leaves_the_frame_s_other_replicates_answered() {
        let batches: Vec<Bytes> = (0..3).map(batch).collect();
        let script = batches.iter().map(|b| (batch_ident(b), AckStatus::Ok));
        let (gate, seen) = (Arc::new(tokio::sync::Semaphore::new(0)), Arc::default());
        let script = Arc::new(script.collect());
        let at = peer(
            PEER_PROTOCOL,
            Fault::None,
            script,
            1,
            gate.clone(),
            Arc::clone(&seen),
        )
        .await;
        let (node, p, _d) = node_of(at, 1).await;
        // another append's replicate, queued as the race leaves it: no sender has taken it
        let (tx, other) = oneshot::channel();
        p.waiting.lock().0.push((batches[1].clone(), 0, tx));
        let first = {
            let (node, p, b) = (node.clone(), p.clone(), batches[0].clone());
            tokio::spawn(async move { node.replicate_to(&p, &b, 0).await })
        };
        while seen.lock().is_empty() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(seen.lock()[0].1, 2, "the frame holds both");
        // the window's one slot is the first caller's; a third waits, and the first is dropped
        let third = {
            let (node, p, b) = (node.clone(), p.clone(), batches[2].clone());
            tokio::spawn(async move { node.replicate_to(&p, &b, 0).await })
        };
        while p.waiting.lock().0.is_empty() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        gate.add_permits(1);
        let ten = Duration::from_secs(10);
        let a = tokio::time::timeout(ten, other)
            .await
            .expect("never answered")
            .expect("failed with its caller");
        assert!(a.unwrap().confirms(batch_ident(&batches[1]), 1));
        let a = tokio::time::timeout(ten, third)
            .await
            .expect("the third was never sent")
            .unwrap()
            .unwrap();
        assert!(a.confirms(batch_ident(&batches[2]), 1), "{a:?}");
        tokio::time::timeout(ten, async {
            while p.waiting.lock().1 != 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the slot was not given back");
    }

    /// Why: a caller's frame dropped where no runtime can take it on (the runtime is gone)
    /// gives its slot of the window back: kept, a window of 1 would send that peer nothing
    /// again. The frame, never to be answered, fails its replicates.
    #[test]
    fn a_caller_s_frame_dropped_with_no_runtime_gives_its_slot_back() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (node, p, _d, (tx, rx)) = rt.block_on(async {
            let gate = Arc::new(tokio::sync::Semaphore::new(0));
            let at = peer(
                PEER_PROTOCOL,
                Fault::None,
                Arc::default(),
                0,
                gate,
                Arc::default(),
            );
            let (node, p, d) = node_of(at.await, 1).await;
            (node, p, d, oneshot::channel::<Result<Ack>>())
        });
        p.waiting.lock().1 = 1;
        let frame = async move {
            let _waiter = tx;
            std::future::pending::<()>().await
        };
        drop(Inline(Some(Box::pin(frame)), node, p.clone()));
        assert_eq!(p.waiting.lock().1, 0);
        assert!(rt.block_on(rx).is_err(), "its replicate was not failed");
    }

    /// Why: a frame is at most `MAX_FRAME_BYTES` (the peer refuses a longer one, failing every
    /// batch in it, again at each retry), so the replicates waiting go in as many frames as it
    /// takes, each holding as many as fit. Batches of 6 MiB: two to a frame; of 8 MiB less
    /// 400 bytes: one, as two pass the frame's limit by less than its 1024 bytes of headroom.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn replicates_that_overfill_a_frame_go_in_the_next_each_frame_as_full_as_fits() {
        overfill(6 << 20, 2).await;
        overfill((8 << 20) - 400, 1).await;
        // two whose parts (`u32 len | time | batch`) pass the limit by 2 bytes only with each
        // batch's accept time counted (8 bytes a batch of a `ReplicateTimed` frame): one to a
        // frame
        let o = batch_of(0, 0).len();
        overfill((MAX_FRAME_BYTES - 1024 + 2) / 2 - 12 - o, 1).await;
    }

    /// A batch of one event of `size` bytes on stream `s{i}`.
    fn batch_of(i: usize, size: usize) -> Bytes {
        let log = LogId {
            stream: format!("s{i}"),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, 0, &[(0, &vec![i as u8; size][..])]).unwrap()
    }

    /// Why (an earlier change's second review): only a `ReplicateTimed` frame a peer may not read goes
    /// again, without times. A `ReplicateMany` to a peer of protocol 6 whose link fails is
    /// not sent again: its replicates fail, and each is retried by its client.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_frame_to_a_peer_before_times_is_not_sent_again() {
        let b = batch(0);
        let script = Arc::new(HashMap::from([(batch_ident(&b), AckStatus::Ok)]));
        let (gate, seen) = (Arc::new(tokio::sync::Semaphore::new(0)), Arc::default());
        let at = peer(6, Fault::Close, script, 0, gate, Arc::clone(&seen)).await;
        let (node, p, _d) = node_of(at, 1).await;
        assert!(node.replicate_to(&p, &b, 0).await.is_err());
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(*seen.lock(), [(Kind::ReplicateMany, 1)]);
    }

    /// Four batches of a payload of `size` to a peer, `fit` of them to a frame.
    async fn overfill(size: usize, fit: usize) {
        let batches: Vec<Bytes> = (0..4).map(|i| batch_of(i, size)).collect();
        let script = batches
            .iter()
            .map(|b| (batch_ident(b), AckStatus::Ok))
            .collect();
        let (gate, seen) = (Arc::new(tokio::sync::Semaphore::new(0)), Arc::default());
        let at = peer(
            PEER_PROTOCOL,
            Fault::None,
            Arc::new(script),
            1,
            gate.clone(),
            Arc::clone(&seen),
        )
        .await;
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.peers = vec![PeerConfig {
            id: 1,
            domain: "b".into(),
            addr: format!("tcp://{at}").parse().unwrap(),
        }];
        (c.rpc_timeout_ms, c.segment_size) = (10_000, 64 << 20);
        c.replicate_frames_in_flight = 1; // (what waits for the frame out goes in the next)
        let node = Node::open(c).await.unwrap();
        let p = node.members().peers[0].clone();
        node.peer_client(&p).await.unwrap();
        let calls: Vec<_> = (batches.iter())
            .map(|b| {
                let (node, p, b) = (node.clone(), p.clone(), b.clone());
                tokio::spawn(async move { node.replicate_to(&p, &b, 0).await })
            })
            .collect();
        let first = loop {
            let first = seen.lock().first().map_or(0, |x: &(Kind, usize)| x.1);
            if first > 0 && first + p.waiting.lock().0.len() == 4 {
                break first;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        };
        gate.add_permits(1);
        for call in calls {
            assert!(call.await.unwrap().unwrap().is_success());
        }
        let counts: Vec<usize> = seen.lock().iter().map(|x| x.1).collect();
        assert!(first <= fit, "{counts:?}");
        assert_eq!(counts[1], fit.min(4 - first), "{counts:?}");
        assert!(counts.iter().all(|&n| n <= fit), "{counts:?}");
        assert_eq!(counts.iter().sum::<usize>(), 4, "{counts:?}");
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]

        /// Why: the origin credits a peer's copy of a batch from that batch's own ack (the
        /// model's `ack_per_batch`): crediting one batch with another's ack, or a frame's batches
        /// from an answer that is not one ack each, counts a copy the peer may not hold, and the
        /// client is told its batch is stored when it is not. Replicates that wait while a frame
        /// is out go in the next frame together (one frame unanswered per peer); each gets its
        /// own ack, in order; a short answer or a closed link fails every batch of the frame
        /// (each is retried alone by its client).
        #[test]
        fn each_replicate_gets_its_own_ack_of_its_frame_and_a_bad_answer_fails_them_all(
            statuses in prop::collection::vec(prop::sample::select(vec![
                AckStatus::Ok, AckStatus::Duplicate, AckStatus::Conflict, AckStatus::Rejected,
                AckStatus::Unknown,
            ]), 1..8),
            fault in prop::sample::select(vec![Fault::None, Fault::Short, Fault::Close]),
        ) {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
            rt.block_on(async {
                let n = statuses.len();
                let batches: Vec<Bytes> = (0..n)
                    .map(|i| {
                        let log = LogId { stream: format!("s{i}"), writer: "w".into(), epoch: 1 };
                        Batch::encode(&log, 0, &[(0, b"x")]).unwrap()
                    })
                    .collect();
                let script: HashMap<u64, AckStatus> =
                    batches.iter().map(batch_ident).zip(statuses.iter().copied()).collect();
                let (gate, seen) = (Arc::new(tokio::sync::Semaphore::new(0)), Arc::default());
                let at = peer(PEER_PROTOCOL, fault, Arc::new(script), 1, gate.clone(), Arc::clone(&seen)).await;
                let d = tempfile::tempdir().unwrap();
                let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
                c.peers = vec![PeerConfig { id: 1, domain: "b".into(), addr: format!("tcp://{at}").parse().unwrap() }];
                (c.rpc_timeout_ms, c.segment_size) = (10_000, 1 << 20);
                c.replicate_frames_in_flight = 1; // (what waits for the frame out goes in the next)
                let node = Node::open(c).await.unwrap();
                let p = node.members().peers[0].clone();
                node.peer_client(&p).await.unwrap();
                let calls: Vec<_> = batches
                    .iter()
                    .map(|b| {
                        let (node, p, b) = (node.clone(), p.clone(), b.clone());
                        tokio::spawn(async move { node.replicate_to(&p, &b, 0).await })
                    })
                    .collect();
                // the first frame is out and unanswered: the rest wait for the next
                loop {
                    let first = seen.lock().first().map_or(0, |x: &(Kind, usize)| x.1);
                    if first > 0 && first + p.waiting.lock().0.len() == n {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                gate.add_permits(1);
                for ((call, b), &status) in calls.into_iter().zip(&batches).zip(&statuses) {
                    let r = call.await.unwrap();
                    match fault {
                        Fault::None => {
                            let a = r.unwrap();
                            prop_assert_eq!(a.status, status);
                            prop_assert_eq!(a.crc, ack_crc(batch_ident(b)));
                        }
                        _ => prop_assert!(r.is_err()),
                    }
                }
                let seen = seen.lock().clone();
                // (with their accept times: the peer says protocol 7)
                prop_assert!(seen.iter().all(|x| x.0 == Kind::ReplicateTimed), "{:?}", seen);
                prop_assert_eq!(seen.iter().map(|x| x.1).sum::<usize>(), n);
                prop_assert_eq!(seen.len(), 1 + (seen[0].1 < n) as usize, "{:?}", seen);
                Ok(())
            })?;
        }
    }
}
