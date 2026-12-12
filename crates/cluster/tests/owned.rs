//! Owned streams at the node's door: an owner's requests (`Control::Promise`, `Own`, `Owned`)
//! to three nodes over TCP, against `owned::Copy` (which `owned::model_owned` holds to the
//! model, `crates/models/src/owned.rs`) and the batches each node should hold.
// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]

use bytes::Bytes;
use icecore_cluster::client::MeshClient;
use icecore_cluster::node::{Node, NodeConfig, PeerConfig};
use icecore_cluster::owned::Copy;
use icecore_cluster::proto::*;
use proptest::prelude::*;
use std::collections::BTreeSet;

/// The longest a step here waits for what it means: a node's answer to a peer, the client's
/// answer, a delete asked again until it is taken. The nodes store through fsyncs, and on a
/// loaded runner a delete took the 5 s the client had ("delete: Err(rpc timeout after
/// 5.000007s)", `owners_keep_the_models_invariants`). A node that is down refuses its
/// connection at once, so no step waits on it.
const PATIENCE: Duration = Duration::from_secs(120);
use std::sync::{Arc, OnceLock};
use std::time::Duration;

struct Cluster {
    cfgs: Vec<NodeConfig>,
    nodes: Vec<Arc<Node>>,
    mc: Arc<MeshClient>,
    /// each node's port, held (`test_util::reserve`) for as long as the cluster lives: a node
    /// stopped (`Step::Kill`) and started again binds it again, and no other test takes it
    _held: Vec<tokio::net::TcpSocket>,
    _dir: tempfile::TempDir,
}

async fn cluster() -> Cluster {
    let dir = tempfile::tempdir().unwrap();
    let (held, at): (Vec<_>, Vec<_>) = (0..3).map(|_| icecore_node::test_util::reserve()).unzip();
    let addrs: Vec<String> = at.iter().map(|a| format!("tcp://{a}")).collect();
    let cfgs: Vec<NodeConfig> = (0..3u32)
        .map(|i| {
            let mut c = icecore_node::test_util::single(
                i,
                ["a", "b", "c"][i as usize],
                dir.path().join(format!("n{i}")),
                "t".into(),
            );
            c.listen_tcp = Some(at[i as usize]);
            c.peers = (0..3u32)
                .filter(|&j| j != i)
                .map(|j| PeerConfig {
                    id: j,
                    domain: ["a", "b", "c"][j as usize].into(),
                    addr: addrs[j as usize].clone(),
                })
                .collect();
            c.rpc_timeout_ms = PATIENCE.as_millis() as u64;
            c.repair_interval_ms = 1_000_000;
            c.segment_size = 1 << 20;
            c
        })
        .collect();
    let mut nodes = vec![];
    for c in &cfgs {
        let n = Node::open(c.clone()).await.unwrap();
        n.spawn_listeners().await.unwrap();
        nodes.push(n);
    }
    let mut mc = Arc::into_inner(
        MeshClient::new(
            addrs.iter().map(|a| a.parse().unwrap()).collect(),
            "t".into(),
        )
        .unwrap(),
    )
    .unwrap();
    mc.rpc_timeout = PATIENCE;
    Cluster {
        cfgs,
        nodes,
        mc: Arc::new(mc),
        _held: held,
        _dir: dir,
    }
}

/// The batch of owner `epoch`'s log at `seq`: the same bytes whoever sends it.
fn batch(stream: &str, epoch: u64, seq: u64) -> Bytes {
    let log = LogId {
        stream: stream.into(),
        writer: OWNER.into(),
        epoch,
    };
    Batch::encode(&log, seq, &[(seq, format!("{epoch}/{seq}").as_bytes())]).unwrap()
}

/// Node `n`'s answer to an owner's request `c`, asked as a peer (a coordinator) asks it: a
/// client's is refused since the owner runs on a node (`OWNER_MOVED`).
async fn ask(cl: &Cluster, n: usize, c: Control) -> (u64, Vec<(u64, u64)>, u64, Option<Refused>) {
    let addr: icecore_cluster::transport::Addr = format!("tcp://{}", cl.cfgs[n].listen_tcp.unwrap())
        .parse()
        .unwrap();
    let conn = icecore_cluster::transport::connect(&addr, PATIENCE)
        .await
        .unwrap();
    let hello = Hello {
        token: "t".into(),
        node_id: Some(((n + 1) % 3) as u32),
        incarnation: Some(1),
        protocol: Some(PEER_PROTOCOL),
    };
    let hello = Bytes::from(serde_json::to_vec(&hello).unwrap());
    conn.call(Kind::Hello, hello, PATIENCE).await.unwrap();
    let body = Bytes::from(serde_json::to_vec(&c).unwrap());
    let f = conn.call(Kind::Control, body, PATIENCE).await.unwrap();
    match serde_json::from_slice(&f.body).unwrap() {
        ControlResp::Copy {
            fence,
            log,
            held,
            refused,
            ..
        } => (fence, log, held, refused),
        r => panic!("{c:?}: {r:?}"),
    }
}

/// A client's owner requests, since the owner runs on a node.
mod props_owner_moved {
    use super::*;

    /// Why: an owner's requests to the nodes are a node's (`icecore_node::owner`): a client's
    /// `Promise` or `Own` (an SDK of a version before it, which ran the owner itself) is refused,
    /// loudly, as forbidden, and fences nothing; a peer's is taken.
    #[test]
    fn a_client_s_promise_is_refused_as_an_sdk_to_upgrade() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let c = cluster().await;
            let promise = |epoch| Control::Promise {
                stream: "old/s".into(),
                epoch,
            };
            let e = c.mc.control(0, &promise(5)).await.unwrap_err();
            let said = format!("{e:#}");
            assert!(
                said.contains("forbidden") && said.contains("upgrade the SDK"),
                "{said}"
            );
            assert_eq!(
                ask(&c, 0, promise(1)).await.3,
                None,
                "a client's promise fenced"
            );
            for n in &c.nodes {
                n.shutdown().await;
            }
        });
    }
}

/// A node as the reference has it: its copy, its floor, the batches it holds.
#[derive(Clone, Default)]
struct Ref {
    copy: Copy,
    floor: u64,
    batches: BTreeSet<(u64, u64)>,
}

impl Ref {
    fn held(&self, c: &Copy) -> u64 {
        c.held(0, |e, s| self.batches.contains(&(e, s)).then_some(s + 1))
    }
}

type Runs = Vec<(u64, u64)>;

/// An owner: the best copy it was handed (rank, held, runs), and what it appended past it.
#[derive(Clone, Default)]
struct Owner {
    best: Option<(u64, u64, Runs)>,
    len: u64,
}

impl Owner {
    /// Its runs (`Control::Own`): the best copy's, cut where it held, then its own epoch's.
    fn runs(&self, e: u64) -> Vec<(u64, u64)> {
        let (_, held, log) = self.best.clone().unwrap_or_default();
        let mut r: Vec<_> = log.into_iter().filter(|x| x.1 < held).collect();
        if r.last().is_none_or(|x| x.0 != e) {
            r.push((e, held));
        }
        r
    }
}

#[derive(Clone, Debug)]
enum Step {
    Promise(u64, usize),
    /// Owner, node, which sequence number of its log (past its end: the next), and whether
    /// its batch is of another owner log than the runs name there.
    Own(u64, usize, u64, bool),
    Delete,
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        2 => (1u64..6, 0usize..3).prop_map(|(o, n)| Step::Promise(o, n)),
        3 => (1u64..6, 0usize..3, 0u64..5, prop::bool::weighted(0.15)).prop_map(|(o, n, k, bad)| Step::Own(o, n, k, bad)),
        1 => Just(Step::Delete),
    ]
}

static C: OnceLock<(tokio::runtime::Runtime, Cluster)> = OnceLock::new();
static CASE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn shared() -> &'static (tokio::runtime::Runtime, Cluster) {
    C.get_or_init(|| {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let c = rt.block_on(cluster());
        (rt, c)
    })
}

async fn walk(c: &Cluster, steps: Vec<Step>) -> Result<(), TestCaseError> {
    let stream = format!(
        "o/{}",
        CASE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    );
    let mut refs = vec![Ref::default(); 3];
    let mut owners = vec![Owner::default(); 6];
    for st in steps {
        match st {
            Step::Promise(o, n) => {
                let got = ask(
                    c,
                    n,
                    Control::Promise {
                        stream: stream.clone(),
                        epoch: o,
                    },
                )
                .await;
                let r = &mut refs[n];
                let want = match r.copy.promise(o, r.floor) {
                    Ok(handed) => {
                        let h = r.held(&handed);
                        // (the runs it holds to, and their last's epoch: rule `rank_held`)
                        let runs = handed.runs_held(h);
                        let rank = runs.last().map_or(0, |r| r.0);
                        let w = &mut owners[o as usize];
                        if w.best.as_ref().is_none_or(|b| (rank, h) > (b.0, b.1)) {
                            w.best = Some((rank, h, runs.clone()));
                            w.len = h;
                        }
                        (handed.fence, runs, h, None)
                    }
                    Err(why) => {
                        // (refused, the copy as it is, its runs held to: an owner's request
                        // alone is answered them whole)
                        let h = r.held(&r.copy);
                        (r.copy.fence, r.copy.runs_held(h), h, Some(why))
                    }
                };
                prop_assert_eq!(got, want, "{:?}", st);
            }
            Step::Own(o, n, k, bad) => {
                let w = &owners[o as usize];
                if w.best.is_none() {
                    continue;
                }
                let runs = w.runs(o);
                let seq = k.min(w.len);
                let e = (runs.iter().rev().find(|x| x.1 <= seq)).unwrap().0;
                let b = batch(&stream, e + 10 * bad as u64, seq);
                let own = Control::Own {
                    stream: stream.clone(),
                    epoch: o,
                    log: runs.clone(),
                    batch: Some(b.to_vec()),
                    gone: 0,
                    acked: 0,
                    ckpt: None,
                };
                let got = ask(c, n, own).await;
                let r = &mut refs[n];
                let want = match r.copy.accept(o, &runs, r.floor) {
                    // (the log is taken, the batch refused)
                    Ok(_) if bad => (
                        r.copy.fence,
                        r.copy.log.clone(),
                        r.held(&r.copy),
                        Some(Refused::Malformed),
                    ),
                    Ok(_) => {
                        r.batches.insert((e, seq));
                        if seq == w.len {
                            owners[o as usize].len += 1;
                        }
                        (r.copy.fence, r.copy.log.clone(), r.held(&r.copy), None)
                    }
                    Err(why) => (r.copy.fence, r.copy.log.clone(), r.held(&r.copy), Some(why)),
                };
                prop_assert_eq!(got, want, "{:?}", st);
            }
            Step::Delete => {
                let floor = match c
                    .mc
                    .control(
                        0,
                        &Control::Delete {
                            stream: stream.clone(),
                        },
                    )
                    .await
                    .unwrap()
                {
                    ControlResp::Deleted { epoch } => epoch,
                    r => panic!("{r:?}"),
                };
                // the floor is just above every owner a node promised (an owner taking over
                // is deleted too) and every owner log a node holds, and no lower than the
                // floor before; with nothing promised or held, nothing is deleted
                let top = (refs.iter())
                    .flat_map(|r| r.batches.iter().map(|b| b.0).chain([r.copy.fence]))
                    .max()
                    .unwrap_or(0);
                let before = refs[0].floor;
                let want = if top > 0 {
                    (top + 1).max(before)
                } else {
                    before
                };
                prop_assert_eq!(floor, want, "the delete's floor");
                for r in refs.iter_mut().filter(|_| floor > 0) {
                    r.floor = r.floor.max(floor);
                    r.batches.retain(|b| b.0 >= floor);
                }
            }
        }
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 24, failure_persistence: None, ..ProptestConfig::default() })]
    /// Why: an owner counts on each node's answer: a promise that fences, a log taken in
    /// place of a loser's, a batch kept only where its log names it, a refusal of a zombie
    /// or of a deleted stream, and how far the node holds the log. Over the wire, any steps
    /// of five owners and deletes, three nodes answer what `owned::Copy` does with the
    /// batches each was sent, and a delete's floor is above every owner a node promised.
    #[test]
    fn model_owned_requests_answer_as_the_copies_do(steps in prop::collection::vec(step(), 1..30)) {
        let (rt, c) = shared();
        rt.block_on(walk(c, steps))?;
    }
}

/// Why: CI's case (run 47213234228): a promise a deleted node refuses answers the runs the
/// copy holds to, as every answer but an owner's request does (rule `rank_held`); the
/// walk's reference expected them whole.
#[test]
fn a_refused_promise_hands_the_runs_the_copy_holds_to() {
    use Step::*;
    let (rt, c) = shared();
    let steps = vec![
        Promise(4, 0),
        Own(4, 2, 0, false),
        Promise(5, 2),
        Own(5, 2, 0, false),
        Delete,
        Promise(1, 2),
    ];
    rt.block_on(walk(c, steps)).unwrap();
}

/// Why: a batch of an owner log appended as any other would pass the owner's fence: a
/// zombie's would be stored. Only `Control::Own` writes an owner log.
#[test]
fn an_owner_log_takes_no_plain_append() {
    let (rt, c) = shared();
    rt.block_on(async {
        let b = batch("o/plain", 1, 0);
        let ack = c.mc.append(0, &b, 2).await;
        assert!(
            ack.is_err()
                || ack
                    .as_ref()
                    .is_ok_and(|a| a.ack.status == AckStatus::Rejected),
            "{ack:?}"
        );
    });
}

/// Why: a node a walk stops (`Step::Kill`) and starts again keeps its port meanwhile. Let go,
/// another test's bind took it and the node's restart failed ("bind 127.0.0.1:40809",
/// `owners_keep_the_models_invariants`, CI run 47541892404).
#[test]
fn a_stopped_node_s_port_is_held_until_it_starts_again() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let c = cluster().await;
        let at = c.cfgs[0].listen_tcp.unwrap();
        c.nodes[0].shutdown().await;
        // (its listener is gone once a connection is refused: `shutdown` aborts it)
        while tokio::net::TcpStream::connect(at).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let other = tokio::net::TcpSocket::new_v4().unwrap();
        assert!(other.bind(at).is_err(), "{at} is free to another test");
    });
}

/// Why: a fence forgotten in a restart lets a zombie write again.
#[test]
fn a_restarted_node_keeps_its_fence() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut c = cluster().await;
        let promise = |epoch| Control::Promise {
            stream: "o/r".into(),
            epoch,
        };
        assert_eq!(ask(&c, 1, promise(4)).await.3, None);
        c.nodes[1].shutdown().await;
        c.nodes[1] = Node::open(c.cfgs[1].clone()).await.unwrap();
        c.nodes[1].spawn_listeners().await.unwrap();
        assert_eq!(ask(&c, 1, promise(3)).await.3, Some(Refused::Fenced(4)));
        let own = Control::Own {
            stream: "o/r".into(),
            epoch: 3,
            log: vec![(3, 0)],
            batch: Some(batch("o/r", 3, 0).to_vec()),
            gone: 0,
            acked: 0,
            ckpt: None,
        };
        assert_eq!(
            ask(&c, 1, own).await,
            (4, vec![], 0, Some(Refused::Fenced(4)))
        );
    });
}

/// Why (the models' `MC_owned_retention_delete`, with `reach` as the code's): a node that
/// takes a newer owner's log before it holds the log's inherited prefix (a catch-up whose
/// source went away after its first request, `Owner::sync`) ranks by the newer owner's epoch
/// holding less, and a takeover that ranks copies by (epoch, held), as `best` does, takes it
/// over an older copy holding an acknowledged entry: that entry's number is given out again.
#[test]
fn a_copy_that_took_a_newer_log_without_its_prefix_never_outranks_an_acknowledged_entry() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let c = cluster().await;
        let s = "o/p";
        let (a, b, cc) = (0, 1, 2);
        let promise = |epoch| Control::Promise {
            stream: s.into(),
            epoch,
        };
        let own = |epoch, log: Vec<(u64, u64)>, b: Option<(u64, u64)>| Control::Own {
            stream: s.into(),
            epoch,
            log,
            batch: b.map(|(e, k)| batch(s, e, k).to_vec()),
            gone: 0,
            acked: 0,
            ckpt: None,
        };
        // owner 1, promised by A and B: seq 0 at A and B (acknowledged), seq 1 at B
        for n in [a, b] {
            assert_eq!(ask(&c, n, promise(1)).await.3, None);
        }
        assert_eq!(ask(&c, a, own(1, vec![(1, 0)], Some((1, 0)))).await.2, 1);
        assert_eq!(ask(&c, b, own(1, vec![(1, 0)], Some((1, 0)))).await.2, 1);
        assert_eq!(ask(&c, b, own(1, vec![(1, 0)], Some((1, 1)))).await.2, 2);
        // owner 2, promised by A and B: B's copy is the best, 2 long (seq 1 inherited)
        for n in [a, b] {
            assert_eq!(ask(&c, n, promise(2)).await.3, None);
        }
        // owner 3 is promised by B, handed (owner 1's log, 2)
        let (_, log_b, held_b, r) = ask(&c, b, promise(3)).await;
        assert_eq!((log_b.clone(), held_b, r), (vec![(1, 0)], 2, None));
        // owner 2 brings A up: its log first (`Owner::sync`), and then its source is gone
        let (_, log_a, held_a, r) = ask(&c, a, own(2, vec![(1, 0), (2, 2)], None)).await;
        assert_eq!(r, None);
        assert_eq!((log_a, held_a), (vec![(1, 0), (2, 2)], 1));
        // owner 1, never fenced at C, writes seq 0 and 1 there: seq 1 acknowledged (B, C)
        assert_eq!(ask(&c, cc, own(1, vec![(1, 0)], Some((1, 0)))).await.2, 1);
        assert_eq!(ask(&c, cc, own(1, vec![(1, 0)], Some((1, 1)))).await.2, 2);
        // owner 3 is promised by A: a majority (A, B); it takes the best copy as `best` does
        let (_, log_a3, held_a3, r) = ask(&c, a, promise(3)).await;
        assert_eq!(r, None);
        let rank = |log: &[(u64, u64)]| log.last().map_or(0, |r| r.0);
        let best = [(rank(&log_b), held_b), (rank(&log_a3), held_a3)]
            .into_iter()
            .max()
            .unwrap();
        assert!(
            best.1 >= 2,
            "owner 3 takes a copy of length {} ({best:?}): seq 1 was acknowledged",
            best.1
        );
    });
}

/// The SDK's owner (`icecore_client::owned::Owner`) against the model's invariants: owners
/// taking over in turn, appends by any of them (superseded ones included), a node killed and
/// started again, deletes.
mod model_owner {
    use super::*;
    use icecore_client::owned::Owner;
    use std::collections::BTreeMap;

    #[derive(Clone, Debug)]
    enum Step {
        Takeover,
        /// Which owner, newest first.
        Append(usize),
        Kill(usize),
        Delete,
        /// Every node up drops what it holds of the stream by retention (F1-2).
        Trim,
        /// Which owner, newest first, writes a checkpoint, or a handoff (F1-4).
        Checkpoint(usize),
        Handoff(usize),
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            2 => Just(Step::Takeover),
            5 => (0usize..3).prop_map(Step::Append),
            1 => (0usize..3).prop_map(Step::Kill),
            1 => Just(Step::Delete),
            1 => Just(Step::Trim),
            2 => (0usize..3).prop_map(Step::Checkpoint),
            1 => (0usize..3).prop_map(Step::Handoff),
        ]
    }

    /// What a reader with its own cursor reads of the stream from node `i`, by sequence number.
    pub(super) async fn read_node(
        c: &Cluster,
        i: usize,
        stream: &str,
    ) -> Result<BTreeMap<u64, Bytes>, String> {
        let (mut cursor, mut got) = (BTreeMap::<(String, u64), u64>::new(), BTreeMap::new());
        loop {
            let req = Control::ReadCursor {
                stream: stream.into(),
                cursor: (cursor.iter())
                    .map(|((w, e), s)| (w.clone(), *e, *s))
                    .collect(),
                max_bytes: 1 << 16,
                times: false,
            };
            let body = Bytes::from(serde_json::to_vec(&req).unwrap());
            let f =
                c.mc.call(i, Kind::Control, body)
                    .await
                    .map_err(|e| format!("{e:#}"))?;
            if f.kind != Kind::Batches {
                return Err(String::from_utf8_lossy(&f.body).into());
            }
            if f.body.is_empty() {
                return Ok(got);
            }
            let mut b = f.body.clone();
            while b.len() >= 4 {
                let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
                let x = Batch::parse(b.slice(4..4 + n)).unwrap();
                b = b.slice(4 + n..);
                for (k, e) in x.events().enumerate() {
                    let seq = x.id.first_seq + k as u64;
                    if got.insert(seq, e.payload).is_some() {
                        return Err(format!("node {i}: seq {seq} twice"));
                    }
                }
                cursor.insert((x.id.log.writer.clone(), x.id.log.epoch), x.end_seq());
            }
        }
    }

    async fn walk(c: &mut Cluster, steps: Vec<Step>) -> Result<(), TestCaseError> {
        let stream = format!(
            "w/{}",
            CASE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        // owners by epoch, newest last, each with whether a delete came after its takeover
        let mut owners: Vec<(Owner, bool)> = vec![];
        let mut acked: BTreeMap<u64, Bytes> = BTreeMap::new();
        // every event acknowledged at its number, deleted ones too
        let mut ever: std::collections::BTreeSet<(u64, Bytes)> = Default::default();
        let (mut epoch, mut down, mut n) = (0u64, None::<usize>, 0u64);
        // (how many were acknowledged, and below which retention may have taken them)
        let (mut count, mut cut) = (0u64, 0u64);
        // the checkpoints acknowledged since the last delete, and the last event acknowledged
        let mut ckpts: BTreeMap<u64, serde_json::Value> = BTreeMap::new();
        let mut last: Option<(u64, Bytes)> = None;
        for st in steps {
            match st {
                Step::Takeover => {
                    epoch += 1;
                    let o = Owner::takeover(c.mc.clone(), &stream, epoch).await;
                    let o =
                        o.map_err(|e| TestCaseError::fail(format!("{st:?} at {epoch}: {e:#}")))?;
                    // NoLostAck: it holds every event acknowledged before it, at its number
                    let log = o
                        .read(cut, u32::MAX)
                        .await
                        .map_err(|e| TestCaseError::fail(format!("{e:#}")))?;
                    let got: BTreeMap<u64, Bytes> = log.into_iter().collect();
                    for (seq, p) in &acked {
                        prop_assert_eq!(
                            got.get(seq),
                            Some(p),
                            "seq {} lost by owner {}",
                            seq,
                            epoch
                        );
                    }
                    prop_assert!(o.len() >= count);
                    // CheckpointOnLog, CheckpointKept (F1-4): the claim's checkpoint is one
                    // acknowledged since the delete, at its number, and reads, past retention
                    let ck = (o.read_checkpoint().await)
                        .map_err(|e| TestCaseError::fail(format!("{st:?} at {epoch}: {e:#}")))?;
                    prop_assert_eq!(ck.as_ref().map(|c| c.0), o.checkpoint_seq());
                    if let Some((k, state)) = &ck {
                        prop_assert_eq!(ckpts.get(k), Some(state), "checkpoint {}", k);
                    }
                    // the stream's last event, a handoff, is the claim's last word
                    let h = (o.last_handoff().await)
                        .map_err(|e| TestCaseError::fail(format!("{e:#}")))?;
                    if let Some((seq, p)) = last.as_ref().filter(|l| l.0 + 1 == o.len()) {
                        let typed = icecore_client::owned::ControlEvent::parse(p);
                        let is = matches!(
                            typed,
                            Some(icecore_client::owned::ControlEvent::Handoff { .. })
                        );
                        prop_assert_eq!(h.as_ref().map(|h| h.0), is.then_some(*seq));
                    }
                    owners.push((o, false));
                }
                Step::Append(k) | Step::Checkpoint(k) | Step::Handoff(k) => {
                    let Some(i) = owners.len().checked_sub(1 + k) else {
                        continue;
                    };
                    n += 1;
                    let state = serde_json::json!({ "n": n });
                    let p = Bytes::from(match st {
                        Step::Checkpoint(_) => icecore_client::owned::ControlEvent::Checkpoint {
                            state: state.clone(),
                        }
                        .encode(),
                        Step::Handoff(_) => icecore_client::owned::ControlEvent::Handoff {
                            from: owners[i].0.epoch(),
                            to: "next".into(),
                            note: format!("{n}"),
                        }
                        .encode(),
                        _ => format!("{n}").into_bytes(),
                    });
                    let superseded = i + 1 < owners.len() || owners[i].1;
                    let o = &mut owners[i].0;
                    let r = match st {
                        Step::Checkpoint(_) => o.checkpoint(n, state.clone()).await,
                        Step::Handoff(_) => o.handoff(n, "next", &format!("{n}")).await,
                        _ => o.append(&[(n, &p)]).await,
                    };
                    match r {
                        Ok(seq) => {
                            // a zombie stops at its next batch; a deleted stream stays deleted
                            prop_assert!(
                                !superseded,
                                "owner {} of {} appended at {}",
                                i,
                                owners.len(),
                                seq
                            );
                            prop_assert!(seq >= cut, "seq {} reused below a trim", seq);
                            prop_assert!(
                                acked.insert(seq, p.clone()).is_none(),
                                "seq {} reused",
                                seq
                            );
                            count += 1;
                            if matches!(st, Step::Checkpoint(_)) {
                                ckpts.insert(seq, state);
                            }
                            last = Some((seq, p));
                        }
                        // (the newest, with a node down: a majority is up, and it may still
                        // be refused only once poisoned by an earlier unknown)
                        Err(e) => {
                            // (or its node down or restarted since: it claims again)
                            let lost = e.reclaim();
                            prop_assert!(
                                superseded || lost || e.to_string().contains("unknown"),
                                "{:#}",
                                e
                            )
                        }
                    }
                }
                Step::Kill(i) => {
                    if let Some(d) = down.take() {
                        c.nodes[d] = Node::open(c.cfgs[d].clone()).await.unwrap();
                        c.nodes[d].spawn_listeners().await.unwrap();
                    }
                    if down.is_none() && i != usize::MAX {
                        c.nodes[i].shutdown().await;
                        down = Some(i);
                    }
                }
                Step::Delete => {
                    let up = (0..3).find(|&i| Some(i) != down).unwrap();
                    let delete = Control::Delete {
                        stream: stream.clone(),
                    };
                    // (a node's link to a peer just started again may fail: a client retries a
                    // delete, which is idempotent, for as long as it waits)
                    let end = std::time::Instant::now() + PATIENCE;
                    let mut r = c.mc.control(up, &delete).await;
                    while r.is_err() && std::time::Instant::now() < end {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        r = c.mc.control(up, &delete).await;
                    }
                    let floor = match r {
                        Ok(ControlResp::Deleted { epoch }) => epoch,
                        r => return Err(TestCaseError::fail(format!("delete: {r:?}"))),
                    };
                    for o in &mut owners {
                        o.1 = true;
                    }
                    acked.clear();
                    (count, cut) = (0, 0);
                    (ckpts, last) = (BTreeMap::new(), None);
                    epoch = epoch.max(floor);
                }
                Step::Trim => {
                    for i in (0..3).filter(|&i| Some(i) != down) {
                        c.nodes[i]
                            .local
                            .store
                            .trim_stream(&stream, None, Some(0), u64::MAX / 2);
                    }
                    cut = acked.keys().next_back().map_or(cut, |s| s + 1);
                    acked.clear();
                    // (the last event too, unless a checkpoint before it keeps it)
                    last = None;
                }
            }
            // ReadsOnlyLog (F1-1): a reader of any node up reads acknowledged events only, each
            // at its number, whatever owners took over or wrote late (the owners' tells come
            // in the background: a reader may read less, never other). A node down during a
            // delete serves the stream until repair brings the delete, as any stream's: what
            // it reads was acknowledged then
            ever.extend(acked.iter().map(|(s, p)| (*s, p.clone())));
            for i in (0..3).filter(|&i| Some(i) != down) {
                let got = read_node(c, i, &stream)
                    .await
                    .map_err(TestCaseError::fail)?;
                for (seq, p) in got {
                    prop_assert!(ever.contains(&(seq, p)), "node {} reads seq {}", i, seq);
                }
            }
        }
        if let Some(d) = down {
            c.nodes[d] = Node::open(c.cfgs[d].clone()).await.unwrap();
            c.nodes[d].spawn_listeners().await.unwrap();
        }
        Ok(())
    }

    /// Why: an owner that goes idle after an append must still have it read: the next request
    /// would carry what it knows acknowledged, but there may be none, and the last event would
    /// be read from no node until the owner wrote again (F1-1, `Owner::tell`). Every node comes
    /// to read every acknowledged event of an idle owner.
    #[test]
    fn an_idle_owner_s_last_append_is_read_from_every_node() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let c = cluster().await;
            let stream = "idle/s";
            let mut o = Owner::takeover(c.mc.clone(), stream, 1).await.unwrap();
            let mut want = BTreeMap::new();
            for n in 0..2u64 {
                let p = Bytes::from(format!("{n}"));
                want.insert(o.append(&[(n, &p)]).await.unwrap(), p);
            }
            // (the tell is a request a node: well within seconds)
            for i in 0..3 {
                let end = std::time::Instant::now() + Duration::from_secs(5);
                loop {
                    let got = read_node(&c, i, stream).await.unwrap();
                    if got == want {
                        break;
                    }
                    assert!(std::time::Instant::now() < end, "node {i} reads {got:?}");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            for n in &c.nodes {
                n.shutdown().await;
            }
        });
    }

    /// Why: a node that missed an owner's append (down, or its request failed: CI's
    /// `model_fork` walk, run 47320982289) must still come to read it while the owner is idle:
    /// nothing else brings it up, and its readers would read short for good (model rule
    /// `catch_up_idle`, `MC_owned_idle_no_catch_up`). A node down for an append, back up,
    /// reads it with no append after.
    #[test]
    fn a_node_down_for_an_idle_owner_s_append_comes_to_read_it() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut c = cluster().await;
            let stream = "probe/s";
            // (run by node 1, which stays up)
            let mut o = Owner::takeover_on(c.mc.clone(), 1, stream, 1)
                .await
                .unwrap();
            c.nodes[0].shutdown().await;
            let p = Bytes::from_static(b"0");
            let seq = o.append(&[(0, &p)]).await.unwrap();
            c.nodes[0] = Node::open(c.cfgs[0].clone()).await.unwrap();
            c.nodes[0].spawn_listeners().await.unwrap();
            let want: BTreeMap<u64, Bytes> = [(seq, p)].into();
            let end = std::time::Instant::now() + Duration::from_secs(10);
            loop {
                let got = read_node(&c, 0, stream).await.unwrap();
                if got == want {
                    break;
                }
                assert!(std::time::Instant::now() < end, "node 0 reads {got:?}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            for n in &c.nodes {
                n.shutdown().await;
            }
        });
    }

    /// Why (review of an earlier change): every append starts a tell, and a tell superseded mid catch-up
    /// went on copying: under a stream of appends, as many copies of one node's catch-up ran at
    /// once as appends came, on the source and the node. A superseded tell stops at its next
    /// batch: once the appends stop, one catch-up at most runs, it brings the node up, and
    /// none outlives the owner.
    #[test]
    fn one_catch_up_at_most_runs_under_a_stream_of_appends() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut c = cluster().await;
            let stream = "catchup/s";
            // (run by node 1, which stays up)
            let mut o = Owner::takeover_on(c.mc.clone(), 1, stream, 1)
                .await
                .unwrap();
            c.nodes[0].shutdown().await;
            let mut want = BTreeMap::new();
            for n in 0..3000u64 {
                let p = Bytes::from(format!("{n}"));
                want.insert(o.append(&[(n, &p)]).await.unwrap(), p);
            }
            c.nodes[0] = Node::open(c.cfgs[0].clone()).await.unwrap();
            c.nodes[0].spawn_listeners().await.unwrap();
            // (each append a tell, each tell a catch-up of node 0's 3000 batches)
            for n in 3000..3030u64 {
                let p = Bytes::from(format!("{n}"));
                want.insert(o.append(&[(n, &p)]).await.unwrap(), p);
            }
            let live = |c: &Cluster| c.nodes[1].local.owners.catch_ups();
            let end = std::time::Instant::now() + Duration::from_secs(2);
            while live(&c) > 1 {
                assert!(
                    std::time::Instant::now() < end,
                    "{} catch-ups at once",
                    live(&c)
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let end = std::time::Instant::now() + Duration::from_secs(60);
            loop {
                let got = read_node(&c, 0, stream).await.unwrap();
                if got == want {
                    break;
                }
                assert!(
                    std::time::Instant::now() < end,
                    "node 0 reads {}",
                    got.len()
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            // (a newer claim drops the owner on its node)
            drop(o);
            let _o = Owner::takeover_on(c.mc.clone(), 1, stream, 2)
                .await
                .unwrap();
            let end = std::time::Instant::now() + Duration::from_secs(3);
            while live(&c) > 0 {
                assert!(
                    std::time::Instant::now() < end,
                    "a catch-up outlives its owner"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            for n in &c.nodes {
                n.shutdown().await;
            }
        });
    }

    /// Why: a node down while the stream was deleted hands a new owner the entries the
    /// delete forgot; the nodes that have the delete refuse that log, and an owner that took
    /// it could never take over: the stream would stay unwritable until repair. (Found by the
    /// walk below.)
    #[test]
    fn an_owner_goes_on_past_a_node_that_missed_a_delete_or_a_batch() {
        use self::Step::*;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut c = cluster().await;
            let r = walk(
                &mut c,
                vec![Takeover, Append(0), Kill(0), Delete, Kill(1), Takeover],
            )
            .await;
            r.unwrap();
            // and a node back from being down, behind by a batch, takes what it lacks when
            // the next append finds a majority only with it (found by the walk too: it held
            // the append's own batch past its gap, and the owner gave up on it)
            let r = walk(
                &mut c,
                vec![Kill(0), Takeover, Append(0), Kill(1), Append(0)],
            )
            .await;
            for n in &c.nodes {
                n.shutdown().await;
            }
            r.unwrap();
        });
    }

    /// Why (review of F1-2): a node down while the others' retention took what it lacks can
    /// be brought up from no node (the model's `CatchUp`): with another node down, a takeover
    /// that needs it never finished, and the stream stayed unwritable.
    #[test]
    fn a_takeover_brings_up_a_node_that_was_down_while_retention_ran() {
        use self::Step::*;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut c = cluster().await;
            let steps = vec![
                Takeover,
                Append(0),
                Kill(2),
                Append(0),
                Append(0),
                Trim,
                Kill(0),
                Takeover,
                Append(0),
            ];
            let r = walk(&mut c, steps).await;
            for n in &c.nodes {
                n.shutdown().await;
            }
            r.unwrap();
        });
    }

    /// A `FetchLog` of `stream`'s owner log `epoch` at node 0 from `from` (below `end`, if
    /// named), by a client (`mc`) or a peer: the kind of frame it answers, or the refusal.
    async fn fetch_at(
        c: &Cluster,
        peer: bool,
        (stream, epoch): (&str, u64),
        (from_seq, end, times): (u64, Option<u64>, bool),
    ) -> anyhow::Result<Kind> {
        let f = Control::FetchLog {
            log: LogId {
                stream: stream.into(),
                writer: OWNER.into(),
                epoch,
            },
            from_seq,
            max_bytes: 1 << 20,
            times,
            end,
        };
        let body = Bytes::from(serde_json::to_vec(&f).unwrap());
        if !peer {
            return (c.mc.call(0, Kind::Control, body).await).map(|f| f.kind);
        }
        let t = Duration::from_secs(5);
        let at = format!("tcp://{}", c.cfgs[0].listen_tcp.unwrap());
        let conn = icecore_cluster::transport::connect(&at.parse()?, t).await?;
        let hello = Hello {
            token: "t".into(),
            node_id: Some(1),
            incarnation: None,
            protocol: Some(PEER_PROTOCOL),
        };
        conn.call(Kind::Hello, serde_json::to_vec(&hello)?.into(), t)
            .await?;
        let f = conn.call(Kind::Control, body, t).await?;
        anyhow::ensure!(
            f.kind != Kind::Error,
            "{}",
            String::from_utf8_lossy(&f.body)
        );
        Ok(f.kind)
    }

    /// `Control::Own` at node 0 of `stream`'s owner log `epoch` (one run, from 0),
    /// acknowledged to `acked`: the batch at `b`, or the gone point (an owner says gone only
    /// below what it knows acknowledged: `Copy::go`). How far the node then holds the log.
    async fn own_at(
        c: &Cluster,
        (stream, epoch): (&str, u64),
        b: Option<u64>,
        gone: u64,
        acked: u64,
    ) -> u64 {
        let own = Control::Own {
            stream: stream.into(),
            epoch,
            log: vec![(epoch, 0)],
            batch: b.map(|s| batch(stream, epoch, s).to_vec()),
            gone,
            acked,
            ckpt: None,
        };
        let (_, _, held, refused) = ask(c, 0, own).await;
        assert_eq!(refused, None);
        held
    }

    /// Why (Jepsen `owned` under `membership`, run 48233758237): an owner takes a gap at the
    /// node it catches another up from for that node's retention, and the node caught up then
    /// holds it as gone, and vouches for it to a hand-off. A node refuses an owner's (a
    /// client's) fetch at a number it neither holds nor holds as gone (it gave the stream up);
    /// past its own retention, or what an owner said went, it answers what follows. A peer's
    /// fetch (repair's, with `times` or, from a node before an earlier change, without) is answered with
    /// what is here, as before: an older peer's repair pass is not cut short at the hole.
    #[test]
    fn a_fetch_at_a_number_the_node_does_not_hold_is_refused_to_an_owner() {
        let (rt, c) = shared();
        rt.block_on(async {
            let s = ("o/hole", 7);
            assert_eq!(own_at(c, s, Some(1), 0, 2).await, 0);
            let hole = fetch_at(c, false, s, (0, None, false)).await;
            assert!(hole.is_err(), "an owner's fetch at the hole: {hole:?}");
            let peer = fetch_at(c, true, s, (0, None, false)).await;
            assert_eq!(peer.unwrap(), Kind::Batches, "an older peer's repair");
            let peer = fetch_at(c, true, s, (0, None, true)).await;
            assert_eq!(peer.unwrap(), Kind::TimedBatches, "repair's");
            assert_eq!(own_at(c, s, None, 1, 2).await, 2, "held, past what went");
            let past = fetch_at(c, false, s, (0, None, false)).await;
            assert_eq!(past.unwrap(), Kind::Batches, "past what an owner said went");
            // a log the node never had (a fetch passed to it before an earlier change's review)
            for end in [Some(1), None] {
                let never = fetch_at(c, false, ("o/never", 7), (0, end, false)).await;
                assert!(never.is_err(), "to {end:?}, a log it never had: {never:?}");
            }
        });
    }

    /// Why (review of an earlier change): an owner takes as gone everything from its fetch's number up to
    /// the first batch the node answers, or to the end it fetches to with none (`Owner::
    /// sync`). A node that holds a number as gone, and nothing past that gone range up to its
    /// next batch (or the end), refuses: the owner would take the hole for gone (OwnedLists
    /// rule `whole_range`).
    #[test]
    fn a_fetch_inside_a_gone_range_that_ends_at_a_hole_is_refused_to_an_owner() {
        let (rt, c) = shared();
        rt.block_on(async {
            // gone 0..2, nothing at 2 and 3, a batch at 4
            let s = ("o/range", 7);
            assert_eq!(own_at(c, s, Some(4), 0, 4).await, 0);
            assert_eq!(own_at(c, s, None, 2, 4).await, 2);
            for end in [None, Some(5)] {
                let hole = fetch_at(c, false, s, (1, end, false)).await;
                assert!(hole.is_err(), "to {end:?}, gone to the hole: {hole:?}");
            }
            let to = fetch_at(c, false, s, (1, Some(2), false)).await;
            assert_eq!(to.unwrap(), Kind::Batches, "to the end of what went");
            let at = fetch_at(c, false, s, (4, Some(5), false)).await;
            assert_eq!(at.unwrap(), Kind::Batches, "at the batch");
            // gone 0..2 and no batch: to its end, and no further; an owner before an earlier change names
            // no end, and the node vouches for its log's end alone
            let s = ("o/range-none", 7);
            assert_eq!(own_at(c, s, None, 2, 2).await, 2);
            for end in [Some(2), None] {
                let to = fetch_at(c, false, s, (0, end, false)).await;
                assert_eq!(to.unwrap(), Kind::Batches, "to {end:?}");
            }
            let past = fetch_at(c, false, s, (0, Some(3), false)).await;
            assert!(past.is_err(), "past what went: {past:?}");
        });
    }

    /// Why: a claim resumes from the stream's checkpoint (F1-4): retention on every node
    /// keeps the log from it (model rule `keep_checkpoint`), the next owner is handed it and
    /// reads it whatever retention took before it, and a handoff its writer leaves last is
    /// the next claim's to read, fencing no one (decision 6: an owner not named takes over).
    #[test]
    fn a_claim_reads_the_checkpoint_retention_kept_and_the_handoff_left_last() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let c = cluster().await;
            let s = "ckpt/s";
            let mut o = Owner::takeover(c.mc.clone(), s, 1).await.unwrap();
            for n in 0..2u64 {
                o.append(&[(n, b"e")]).await.unwrap();
            }
            let state = serde_json::json!({ "step": 2 });
            let k = o.checkpoint(2, state.clone()).await.unwrap();
            // (its own, read from any node of its log)
            assert_eq!(o.read_checkpoint().await.unwrap(), Some((k, state.clone())));
            o.append(&[(3, b"after")]).await.unwrap();
            o.told().await;
            for n in &c.nodes {
                n.local.store.trim_stream(s, None, Some(0), u64::MAX / 2);
            }
            let mut o2 = Owner::takeover(c.mc.clone(), s, 2).await.unwrap();
            assert_eq!(o2.checkpoint_seq(), Some(k));
            assert_eq!(o2.read_checkpoint().await.unwrap(), Some((k, state)));
            let tail = o2.read(k, u32::MAX).await.unwrap();
            assert_eq!(tail.iter().map(|e| e.0).collect::<Vec<_>>(), vec![k, k + 1]);
            assert_eq!(o2.last_handoff().await.unwrap(), None);
            let h = o2.handoff(4, "worker-b", "over to you").await.unwrap();
            let o3 = Owner::takeover(c.mc.clone(), s, 3).await.unwrap();
            let want = Some((h, 2, "worker-b".to_string(), "over to you".to_string()));
            assert_eq!(o3.last_handoff().await.unwrap(), want);
            for n in &c.nodes {
                n.shutdown().await;
            }
        });
    }

    /// Why: CI's case (an earlier change's test-velo, run 47022556114): after retention took an
    /// acknowledged event on the nodes that held it, a takeover with a node down and two more
    /// kills, the next owner numbered from below what was acknowledged.
    #[test]
    fn a_takeover_after_retention_and_kills_numbers_on_from_what_was_acknowledged() {
        use self::Step::*;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut c = cluster().await;
            let steps = vec![
                Takeover,
                Kill(2),
                Append(0),
                Kill(1),
                Trim,
                Takeover,
                Kill(2),
                Kill(0),
                Takeover,
            ];
            let r = walk(&mut c, steps).await;
            for n in &c.nodes {
                n.shutdown().await;
            }
            r.unwrap();
        });
    }

    /// Why: the walk's case on main: a checkpoint, a node killed, a delete, the next killed
    /// (the first back), a checkpoint, then a takeover that needs a node which missed the delete.
    #[test]
    fn a_takeover_after_a_delete_a_node_missed_finds_its_quorum() {
        use self::Step::*;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut c = cluster().await;
            let steps = vec![
                Takeover,
                Checkpoint(0),
                Kill(1),
                Append(0),
                Delete,
                Kill(2),
                Checkpoint(0),
                Takeover,
            ];
            let r = walk(&mut c, steps).await;
            for n in &c.nodes {
                n.shutdown().await;
            }
            r.unwrap();
        });
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 64, failure_persistence: None, ..ProptestConfig::default() })]
        /// Why: what an owned stream promises: no sequence number acknowledged is lost or given
        /// to another event across takeovers, a node killed or a delete; a superseded owner
        /// stops at its next batch; nothing an owner from before a delete appends is
        /// acknowledged after it (the model's `NoLostAck`, `DeletedStaysDeleted`).
        #[test]
        fn owners_keep_the_models_invariants(steps in prop::collection::vec(step(), 1..24)) {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
            rt.block_on(async {
                let mut c = cluster().await;
                let r = walk(&mut c, steps).await;
                for n in &c.nodes { n.shutdown().await; }
                r
            })?;
        }
    }
}

/// An owner's reads from any sequence number (`Owner::read`), against a reference read of the
/// events it appended.
mod model_owner_read {
    use super::*;
    use icecore_client::owned::Owner;

    /// A batch of this many events, and whether a new owner takes the stream over before it.
    fn batches() -> impl Strategy<Value = Vec<(usize, bool)>> {
        prop::collection::vec((1usize..6, prop::bool::weighted(0.2)), 1..8)
    }

    /// Why: a superseded owner's batch that only a minority took (its append refused) stays in
    /// that node's copy of the old run, past the run's end in the new owner's log; a node
    /// answers the run's batches whole, so only the run's end keeps it out of a read (the
    /// review of an earlier change). Read from the node that holds it, from every sequence number, the new
    /// owner's events are the reference's, and the loser's is never read.
    #[test]
    fn a_read_leaves_out_a_superseded_owner_s_batch_past_its_run() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut c = cluster().await;
            let restart = |c: &mut Cluster, i: usize| {
                let cfg = c.cfgs[i].clone();
                async move {
                    let n = Node::open(cfg).await.unwrap();
                    n.spawn_listeners().await.unwrap();
                    n
                }
            };
            let stream = "loser/s";
            // (run by node 0, which takes its batch alone; the next owner by node 1, which stays up)
            let mut a = Owner::takeover_on(c.mc.clone(), 0, stream, 1)
                .await
                .unwrap();
            a.append(&[(0, b"a0")]).await.unwrap();
            // (only node 0 takes the old owner's next batch: refused, at a minority)
            c.nodes[1].shutdown().await;
            c.nodes[2].shutdown().await;
            assert!(a.append(&[(0, b"loser"), (0, b"loser")]).await.is_err());
            c.nodes[1] = restart(&mut c, 1).await;
            c.nodes[2] = restart(&mut c, 2).await;
            // (a new owner from the other two, which never saw it)
            c.nodes[0].shutdown().await;
            let mut b = Owner::takeover_on(c.mc.clone(), 1, stream, 2)
                .await
                .unwrap();
            b.append(&[(0, b"b1")]).await.unwrap();
            c.nodes[0] = restart(&mut c, 0).await;
            // (node 0 brought up to the new owner's log: with node 2 down, it is needed)
            c.nodes[2].shutdown().await;
            b.append(&[(0, b"b2"), (0, b"b3")]).await.unwrap();
            let all: Vec<Bytes> = ["a0", "b1", "b2", "b3"].map(Bytes::from).to_vec();
            for from in 0..=all.len() as u64 {
                let got = b.read(from, 1 << 20).await.unwrap();
                let want: Vec<(u64, Bytes)> = (all.iter().cloned().enumerate())
                    .map(|(i, p)| (i as u64, p))
                    .skip(from as usize)
                    .collect();
                assert_eq!(got, want, "from {from}");
            }
            for n in &c.nodes {
                n.shutdown().await;
            }
        });
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 32, failure_persistence: None, ..ProptestConfig::default() })]
        /// Why: a read from a sequence number inside a batch (an offset a client made up, or a
        /// fork's sub-offset) was answered nothing ("holds nothing at"), as a fetch answers
        /// the batches from a sequence number on. A read from any sequence number gets the
        /// events from it, in order, as the reference has them, however the owner's appends
        /// fell into batches and runs, and whatever the most it asks for.
        #[test]
        fn an_owner_reads_from_any_sequence_number(batches in batches(), max in 1u32..64) {
            let (rt, c) = shared();
            rt.block_on(async {
                let n = CASE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let stream = format!("r/{n}");
                let mut epoch = 1;
                let mut o = Owner::takeover(c.mc.clone(), &stream, epoch).await.unwrap();
                let mut all: Vec<Bytes> = vec![];
                for (k, (size, takeover)) in batches.into_iter().enumerate() {
                    if takeover {
                        epoch += 1;
                        o = Owner::takeover(c.mc.clone(), &stream, epoch).await.unwrap();
                    }
                    let ps: Vec<Bytes> = (0..size).map(|i| Bytes::from(format!("{k}.{i}"))).collect();
                    let events: Vec<(u64, &[u8])> = ps.iter().map(|p| (0, &p[..])).collect();
                    o.append(&events).await.unwrap();
                    all.extend(ps);
                }
                for from in 0..=all.len() as u64 {
                    let got = o.read(from, max).await.map_err(|e| TestCaseError::fail(format!("from {from}: {e:#}")))?;
                    let want: Vec<(u64, Bytes)> = (all.iter().cloned().enumerate())
                        .map(|(i, p)| (i as u64, p))
                        .skip(from as usize)
                        .take(got.len())
                        .collect();
                    prop_assert_eq!(&got, &want, "from {}", from);
                    prop_assert!(got.is_empty() == (from == all.len() as u64), "from {}: {:?}", from, got);
                }
                Ok(())
            })?;
        }
    }
}

/// A delete fenced at an owner's epoch (`Control::DeleteOwned`) on three nodes, as the Durable
/// Streams door sends it (crates/models/src/durable.rs, rule `fenced_delete`).
mod model_fenced_delete {
    use super::*;

    /// Why: a Durable Streams gateway deletes an expired stream as the owner it took over as;
    /// another gateway that took the stream over since was acknowledged a write, which an
    /// unfenced delete wiped (the review of an earlier change). A delete fenced at the first owner's epoch is
    /// refused through any node, and deletes nothing; at the newest owner's it deletes.
    #[test]
    fn a_delete_fenced_at_an_owner_s_epoch_deletes_nothing_once_a_newer_owner_is_promised() {
        use icecore_client::owned::Owner;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let c = cluster().await;
            let stream = "fenced/s";
            let mut first = Owner::takeover(c.mc.clone(), stream, 10).await.unwrap();
            first.append(&[(0, b"a")]).await.unwrap();
            // (an owner asks whether it still holds the stream with a read that fences no one)
            assert!(first.current().await.unwrap());
            let mut second = Owner::takeover(c.mc.clone(), stream, 20).await.unwrap();
            assert!(!first.current().await.unwrap() && second.current().await.unwrap());
            second.append(&[(0, b"b")]).await.unwrap();
            let delete = |epoch| Control::DeleteOwned {
                stream: stream.into(),
                epoch,
            };
            for n in 0..3 {
                let e = c.mc.control(n, &delete(10)).await.unwrap_err();
                assert!(format!("{e:#}").contains("fenced"), "node {n}: {e:#}");
            }
            assert_eq!(second.read(0, 1 << 20).await.unwrap().len(), 2);
            assert!(second.append(&[(0, b"c")]).await.is_ok());
            let floor = c.mc.control(0, &delete(20)).await.unwrap();
            assert!(floor.deleted().unwrap() > 20, "{floor:?}");
            assert!(second.append(&[(0, b"d")]).await.is_err());
            assert!(!second.current().await.unwrap(), "deleted above it");
            // (and with no majority to answer, it cannot say)
            c.nodes[1].shutdown().await;
            c.nodes[2].shutdown().await;
            assert!(second.current().await.is_err());
        });
    }
}

/// Forks by copy (F2-0) on three nodes over TCP, against the model's steps
/// (`crates/models/src/fork.rs`, `Forks`): A's owner appends and is taken over, fork attempts
/// of A at `at` to B are cut short at any point (the gateway killed mid-fork) and retried,
/// another client claims B and writes, and the fork's owner writes B's own events. After
/// every step a reader of any node reads, of B, A's committed events each at its number and
/// a fork event only at its `at` after all of them (`CommittedOnly`, `NoSuperseded`,
/// `PrefixIntact`, `Provenance`); an owner of B a newer claim superseded is refused
/// (`Fenced`); and a fork with nothing in its way finishes.
#[cfg(feature = "agents")]
mod model_fork {
    use super::*;
    use icecore_client::owned::{ForkRefused, Owner, fork_event};

    /// `owned::fork`, its owner.
    async fn fork(
        cl: &icecore_client::Client,
        from: &str,
        at: u64,
        to: &str,
        epoch: u64,
    ) -> icecore_client::Result<Option<Owner>> {
        Ok(icecore_client::owned::fork(cl, from, at, to, epoch).await?.0)
    }
    use std::collections::BTreeMap;

    #[derive(Clone, Debug)]
    enum Step {
        AAppend,
        ATakeover,
        /// A fork attempt: at the walk's `at` or one past it, cut short after this many µs.
        Fork(bool, Option<u64>),
        Claim,
        Own,
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            4 => Just(Step::AAppend),
            1 => Just(Step::ATakeover),
            4 => (prop::bool::weighted(0.15), prop::option::of(0u64..30_000))
                .prop_map(|(o, cut)| Step::Fork(o, cut)),
            1 => Just(Step::Claim),
            2 => Just(Step::Own),
        ]
    }

    fn client(c: &Cluster) -> icecore_client::Client {
        let addrs: Vec<String> = (c.cfgs.iter())
            .map(|n| format!("tcp://{}", n.listen_tcp.unwrap()))
            .collect();
        icecore_client::Client::connect_with_timeout(&addrs, "t", PATIENCE).unwrap()
    }

    /// Until every node reads `want` of `stream` (an owner tells the nodes what is
    /// acknowledged in the background).
    async fn read_everywhere(c: &Cluster, stream: &str, want: &[Bytes]) {
        let want: BTreeMap<u64, Bytes> = (want.iter().cloned().enumerate())
            .map(|(i, p)| (i as u64, p))
            .collect();
        for i in 0..3 {
            let end = std::time::Instant::now() + Duration::from_secs(10);
            while model_owner::read_node(c, i, stream).await.unwrap() != want {
                assert!(
                    std::time::Instant::now() < end,
                    "node {i} reads {stream} short"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }

    fn fail(e: impl std::fmt::Display) -> TestCaseError {
        TestCaseError::fail(e.to_string())
    }

    async fn walk(c: &Cluster, at: u64, steps: Vec<Step>) -> Result<(), TestCaseError> {
        let n = CASE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (a_name, b_name) = (format!("f/{n}/a"), format!("f/{n}/b"));
        let cl = client(c);
        let mut a_epoch = 1;
        let mut a = Owner::takeover(c.mc.clone(), &a_name, a_epoch)
            .await
            .map_err(fail)?;
        let mut a_acked: Vec<Bytes> = vec![];
        // B's claims by epoch: the fork's owner, and whether a newer claim superseded it
        // (None: it may have, by an attempt cut short)
        let mut b_epoch = 0u64;
        let mut pen: Option<(Owner, Option<bool>)> = None;
        // B holds what a fork at `at` refuses: another's event, or a copy past `at`
        let mut other = false;
        let mut e = 0u64;
        for st in steps {
            e += 1;
            match &st {
                Step::AAppend => {
                    let p = Bytes::from(format!("a{e}"));
                    a.append(&[(e, &p)]).await.map_err(fail)?;
                    a_acked.push(p);
                    read_everywhere(c, &a_name, &a_acked).await;
                }
                Step::ATakeover => {
                    a_epoch += 1;
                    let old = std::mem::replace(
                        &mut a,
                        Owner::takeover(c.mc.clone(), &a_name, a_epoch)
                            .await
                            .map_err(fail)?,
                    );
                    // the superseded owner's late event is refused, and never read
                    let mut old = old;
                    prop_assert!(old.append(&[(e, b"late")]).await.is_err());
                    read_everywhere(c, &a_name, &a_acked).await;
                }
                Step::Fork(past, cut) => {
                    let at = at + *past as u64;
                    b_epoch += 1;
                    let f = fork(&cl, &a_name, at, &b_name, b_epoch);
                    let r = match cut {
                        Some(us) => tokio::time::timeout(Duration::from_micros(*us), f)
                            .await
                            .ok(),
                        None => Some(f.await),
                    };
                    // a copy past the walk's `at` is in B's way
                    other |= *past && at <= a_acked.len() as u64;
                    // (whole, or refused before it claims B: no claim; a copy refused or
                    // fenced may have claimed)
                    let claimed = match &r {
                        None => None,
                        Some(Ok(o)) => Some(o.is_some()),
                        Some(Err(e)) => match e.downcast_ref::<ForkRefused>() {
                            Some(ForkRefused::Conflict) => None,
                            Some(_) => Some(false),
                            None => Some(true),
                        },
                    };
                    if let Some(p) = &mut pen {
                        p.1 = match claimed {
                            Some(false) => p.1,
                            Some(true) => Some(true),
                            None => p.1.filter(|&s| s),
                        };
                    }
                    let finished = matches!(r, Some(Ok(_)));
                    match r {
                        None | Some(Ok(None)) => {}
                        Some(Ok(Some(mut o))) => {
                            prop_assert!(at <= a_acked.len() as u64, "forked past A's end");
                            let mut b = vec![];
                            while (b.len() as u64) <= at {
                                let got = o.read(b.len() as u64, 1 << 20).await.map_err(fail)?;
                                prop_assert!(!got.is_empty());
                                b.extend(got.into_iter().map(|e| e.1));
                            }
                            let mut want = a_acked[..at as usize].to_vec();
                            want.push(Bytes::from(fork_event(&a_name, at)));
                            prop_assert_eq!(&b[..=at as usize], &want[..]);
                            if *past {
                                other = true;
                            }
                            // (the fork's owner writes on)
                            let p = Bytes::from(format!("o{e}"));
                            o.append(&[(e, &p)]).await.map_err(fail)?;
                            pen = Some((o, Some(false)));
                        }
                        Some(Err(err)) => match err.downcast_ref::<ForkRefused>() {
                            Some(ForkRefused::BeyondEnd(len)) => {
                                prop_assert_eq!(*len, a_acked.len() as u64);
                                prop_assert!(at > *len);
                            }
                            Some(ForkRefused::Conflict | ForkRefused::Exists) => {
                                prop_assert!(other, "{:#}", err)
                            }
                            r => return Err(fail(format!("{st:?}: {r:?} {err:#}"))),
                        },
                    }
                    // a fork with nothing in its way, not cut short, finishes
                    if cut.is_none() && !other && at <= a_acked.len() as u64 {
                        prop_assert!(finished, "{:?} did not finish", st);
                    }
                }
                Step::Claim => {
                    b_epoch += 1;
                    if let Some(p) = &mut pen {
                        p.1 = Some(true);
                    }
                    let mut o = Owner::takeover(c.mc.clone(), &b_name, b_epoch)
                        .await
                        .map_err(fail)?;
                    o.append(&[(e, format!("x{e}").as_bytes())])
                        .await
                        .map_err(fail)?;
                    other = true;
                }
                Step::Own => {
                    if let Some((o, superseded)) = &mut pen {
                        let r = o.append(&[(e, format!("o{e}").as_bytes())]).await;
                        if let Some(s) = *superseded {
                            prop_assert_eq!(r.is_ok(), !s, "{:?}", r);
                        }
                        *superseded = Some(r.is_err());
                    }
                }
            }
            // what any node's reader reads of B: A's committed events each at its number, and
            // a fork event only at its `at`, after A's first `at`
            for i in 0..3 {
                let got = model_owner::read_node(c, i, &b_name).await.map_err(fail)?;
                for (&seq, p) in &got {
                    let s = String::from_utf8_lossy(p);
                    if s.starts_with('a') {
                        prop_assert_eq!(a_acked.get(seq as usize), Some(p), "B's {}", seq);
                    }
                    if s.starts_with('{') {
                        let v: serde_json::Value = serde_json::from_slice(p).unwrap();
                        let j = v["at"].as_u64().unwrap();
                        prop_assert_eq!(seq, j, "a fork event out of place");
                        for k in 0..j {
                            prop_assert_eq!(got.get(&k), a_acked.get(k as usize), "B's {}", k);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    async fn read(o: &Owner) -> Vec<Bytes> {
        o.read(0, u32::MAX)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.1)
            .collect()
    }

    /// Why: a fork copies A's events at their numbers, then its event; a retry after a crash
    /// at any point goes on and gives the same B; one after the fork finished returns it; a
    /// fork at another point, of a plain stream, or past A's end is refused.
    #[test]
    fn a_fork_resumes_returns_and_refuses() {
        let (rt, c) = shared();
        rt.block_on(async {
            let cl = client(c);
            let (a_name, b_name) = ("fx/a", "fx/b");
            let mut a = Owner::takeover(c.mc.clone(), a_name, 1).await.unwrap();
            let events: Vec<Bytes> = (0..5).map(|i| Bytes::from(format!("a{i}"))).collect();
            for (i, p) in events.iter().enumerate() {
                a.append(&[(i as u64, p)]).await.unwrap();
            }
            read_everywhere(c, a_name, &events).await;
            // a crashed fork's B: A's first two copied, no fork event
            let mut b = Owner::takeover(c.mc.clone(), b_name, 1).await.unwrap();
            b.append(&[(0, &events[0]), (1, &events[1])]).await.unwrap();
            let mut o = fork(&cl, a_name, 3, b_name, 2).await.unwrap().unwrap();
            assert_eq!(o.len(), 4);
            let fe = Bytes::from(fork_event(a_name, 3));
            let mut want = events[..3].to_vec();
            want.push(fe.clone());
            assert_eq!(read(&o).await, want);
            // the superseded crashed fork is fenced
            assert!(b.append(&[(9, b"late")]).await.is_err());
            o.append(&[(9, b"own")]).await.unwrap();
            // a retry finds it whole, and leaves its owner be, its own event kept
            assert!(fork(&cl, a_name, 3, b_name, 3).await.unwrap().is_none());
            o.append(&[(10, b"own")]).await.unwrap();
            want.extend([Bytes::from_static(b"own"), Bytes::from_static(b"own")]);
            assert_eq!(read(&o).await, want);
            let refused = |r: icecore_client::Result<Option<Owner>>| {
                r.err()
                    .and_then(|e| e.downcast_ref::<ForkRefused>().copied())
            };
            assert_eq!(
                refused(fork(&cl, a_name, 2, b_name, 4).await),
                Some(ForkRefused::Conflict)
            );
            assert_eq!(
                refused(fork(&cl, a_name, 6, "fx/c", 1).await),
                Some(ForkRefused::BeyondEnd(5))
            );
            // a plain stream
            let mut p = cl.producer("fx/plain", "w");
            p.send(0, b"", b"plain");
            p.sync().await.unwrap();
            assert_eq!(
                refused(fork(&cl, "fx/plain", 1, "fx/d", 1).await),
                Some(ForkRefused::NotOwned)
            );
            // a fork at 0: its event alone
            let o = fork(&cl, a_name, 0, "fx/e", 1).await.unwrap().unwrap();
            assert_eq!(read(&o).await, vec![Bytes::from(fork_event(a_name, 0))]);
        });
    }

    /// Why: a fork that is refused, or that finds its B whole, takes nothing over: B's owner
    /// writes on (the review's finding: a fork took B over before it looked, and fenced a live
    /// writer only to answer 409). B that exists and is no fork of A, a writer's stream or
    /// another owner's, is refused, and keeps its own; so is a prefix that matches A's bytes
    /// but not their times. A fork far past A's end is refused before anything is read or
    /// claimed, and two forks of one B at once leave it this fork.
    #[test]
    fn a_fork_fences_no_owner_it_does_not_write_for() {
        let (rt, c) = shared();
        rt.block_on(async {
            let cl = client(c);
            let a_name = "fr/a";
            let mut a = Owner::takeover(c.mc.clone(), a_name, 1).await.unwrap();
            let events: Vec<Bytes> = (0..3).map(|i| Bytes::from(format!("a{i}"))).collect();
            for (i, p) in events.iter().enumerate() {
                a.append(&[(i as u64, p)]).await.unwrap();
            }
            read_everywhere(c, a_name, &events).await;
            let refused = |r: icecore_client::Result<Option<Owner>>| {
                r.err()
                    .and_then(|e| e.downcast_ref::<ForkRefused>().copied())
            };
            let mut o = fork(&cl, a_name, 2, "fr/b", 1).await.unwrap().unwrap();
            o.append(&[(9, b"own")]).await.unwrap();
            assert_eq!(
                refused(fork(&cl, a_name, 1, "fr/b", 2).await),
                Some(ForkRefused::Conflict)
            );
            assert!(fork(&cl, a_name, 2, "fr/b", 3).await.unwrap().is_none());
            o.append(&[(9, b"own")])
                .await
                .expect("B's owner was fenced");
            // a writer's stream
            let mut p = cl.producer("fr/plain", "w");
            p.send(0, b"", b"plain");
            p.sync().await.unwrap();
            assert_eq!(
                refused(fork(&cl, a_name, 2, "fr/plain", 1).await),
                Some(ForkRefused::Exists)
            );
            let copies = ask(
                c,
                0,
                Control::Owned {
                    stream: "fr/plain".into(),
                },
            )
            .await;
            assert!(
                copies.1.is_empty(),
                "the writer's stream was taken over: {copies:?}"
            );
            // another owner's stream, and one with A's bytes at other times
            for (name, ev) in [
                ("fr/other", (0, &b"x"[..])),
                ("fr/times", (99, &events[0][..])),
            ] {
                let mut x = Owner::takeover(c.mc.clone(), name, 1).await.unwrap();
                x.append(&[ev]).await.unwrap();
                read_everywhere(c, name, &[Bytes::copy_from_slice(ev.1)]).await;
                assert_eq!(
                    refused(fork(&cl, a_name, 2, name, 2).await),
                    Some(ForkRefused::Exists)
                );
                x.append(&[(1, b"y")]).await.expect("its owner was fenced");
            }
            // another owner's event every node holds and no reader was told of yet (its
            // owner's `acked` not sent): B is no fork, and its owner is not fenced
            for n in 0..3 {
                ask(
                    c,
                    n,
                    Control::Promise {
                        stream: "fr/untold".into(),
                        epoch: 1,
                    },
                )
                .await;
                let own = Control::Own {
                    stream: "fr/untold".into(),
                    epoch: 1,
                    log: vec![(1, 0)],
                    batch: Some(batch("fr/untold", 1, 0).to_vec()),
                    gone: 0,
                    acked: 0,
                    ckpt: None,
                };
                assert_eq!(ask(c, n, own).await.2, 1);
            }
            assert_eq!(
                refused(fork(&cl, a_name, 2, "fr/untold", 2).await),
                Some(ForkRefused::Exists)
            );
            let (fence, ..) = ask(
                c,
                0,
                Control::Owned {
                    stream: "fr/untold".into(),
                },
            )
            .await;
            assert_eq!(fence, 1, "the untold owner was fenced");
            // far past A's end: refused at once, nothing claimed
            let t = std::time::Instant::now();
            assert_eq!(
                refused(fork(&cl, a_name, u64::MAX, "fr/far", 1).await),
                Some(ForkRefused::BeyondEnd(3))
            );
            assert!(t.elapsed() < Duration::from_secs(5));
            let copies = ask(
                c,
                0,
                Control::Owned {
                    stream: "fr/far".into(),
                },
            )
            .await;
            assert!(copies.1.is_empty(), "{copies:?}");
            // two forks of one B at once
            let (x, y) = tokio::join!(
                fork(&cl, a_name, 3, "fr/two", 1),
                fork(&cl, a_name, 3, "fr/two", 2)
            );
            assert!(x.is_ok() || y.is_ok(), "{:?} {:?}", x.err(), y.err());
            let mut want = events.clone();
            want.push(Bytes::from(fork_event(a_name, 3)));
            read_everywhere(c, "fr/two", &want).await;
        });
    }

    /// Why: a crashed fork's events that every node holds and no reader was told of yet (its
    /// owner's `acked` not sent) are compared before B is claimed: a prefix of A's goes on
    /// from where it got to, one with the fork event is whole and its owner left be. (Found
    /// by the diff's mutants: no test reached that compare past its first event.) And the
    /// SDK's `Client::fork` forks.
    #[test]
    fn a_fork_resumes_over_events_no_reader_was_told_of() {
        let (rt, c) = shared();
        rt.block_on(async {
            let cl = client(c);
            let a_name = "fu/a";
            let mut a = Owner::takeover(c.mc.clone(), a_name, 1).await.unwrap();
            let events: Vec<Bytes> = (0..3).map(|i| Bytes::from(format!("a{i}"))).collect();
            for (i, p) in events.iter().enumerate() {
                a.append(&[(i as u64, p)]).await.unwrap();
            }
            read_everywhere(c, a_name, &events).await;
            let untold = |stream: &'static str, evs: Vec<(u64, Vec<u8>)>| async move {
                let log = LogId {
                    stream: stream.into(),
                    writer: OWNER.into(),
                    epoch: 1,
                };
                let evs: Vec<(u64, &[u8])> = evs.iter().map(|(t, p)| (*t, &p[..])).collect();
                let b = Batch::encode(&log, 0, &evs).unwrap();
                for n in 0..3 {
                    ask(
                        c,
                        n,
                        Control::Promise {
                            stream: stream.into(),
                            epoch: 1,
                        },
                    )
                    .await;
                    let own = Control::Own {
                        stream: stream.into(),
                        epoch: 1,
                        log: vec![(1, 0)],
                        batch: Some(b.to_vec()),
                        gone: 0,
                        acked: 0,
                        ckpt: None,
                    };
                    assert_eq!(ask(c, n, own).await.2, evs.len() as u64);
                }
            };
            let a_ev = |i: usize| (i as u64, events[i].to_vec());
            // two of A's copied: the fork goes on at 2
            untold("fu/half", vec![a_ev(0), a_ev(1)]).await;
            let o = fork(&cl, a_name, 3, "fu/half", 2).await.unwrap().unwrap();
            let mut want = events.clone();
            want.push(Bytes::from(fork_event(a_name, 3)));
            assert_eq!(read(&o).await, want);
            // copied and its fork event written: whole, its owner not fenced
            untold(
                "fu/whole",
                vec![a_ev(0), a_ev(1), (7, fork_event(a_name, 2))],
            )
            .await;
            assert!(fork(&cl, a_name, 2, "fu/whole", 2).await.unwrap().is_none());
            let (fence, ..) = ask(
                c,
                0,
                Control::Owned {
                    stream: "fu/whole".into(),
                },
            )
            .await;
            assert_eq!(fence, 1, "the fork's owner was fenced");
            // A whose copies hold events its readers were not told of: past what they read
            untold("fu/ua", vec![a_ev(0), a_ev(1)]).await;
            let r = fork(&cl, "fu/ua", 2, "fu/ub", 1).await;
            assert_eq!(
                r.err()
                    .and_then(|e| e.downcast_ref::<ForkRefused>().copied()),
                Some(ForkRefused::BeyondEnd(0))
            );
            // the SDK's fork
            let o = cl.fork(a_name, 2, "fu/sdk").await.unwrap().unwrap();
            assert_eq!(read(&o).await[2], Bytes::from(fork_event(a_name, 2)));
        });
    }

    /// Why: a fork of a large stream is copied in batches an append takes (a node takes a
    /// batch within its segment and frame), an event larger than a batch alone; and the fork
    /// event is stamped with the time it was written, in microseconds. (Found by the diff's
    /// mutants: a copy in one append, or one that never took an event past a batch's bytes,
    /// passed every other test.)
    #[test]
    fn a_large_fork_is_copied_in_batches_an_append_takes() {
        let (rt, c) = shared();
        rt.block_on(async {
            let cl = client(c);
            let (a_name, b_name) = ("fl/a", "fl/b");
            let mut a = Owner::takeover(c.mc.clone(), a_name, 1).await.unwrap();
            // one event past a batch's 256 KiB, then 5 MiB of events of other sizes
            let events: Vec<Bytes> = std::iter::once(300 << 10)
                .chain((0..24).map(|i| (200 << 10) + i * 1024))
                .enumerate()
                .map(|(i, n)| Bytes::from(vec![i as u8; n]))
                .collect();
            for (i, p) in events.iter().enumerate() {
                a.append(&[(i as u64, p)]).await.unwrap();
            }
            read_everywhere(c, a_name, &events).await;
            let before = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_micros() as u64;
            let o = fork(&cl, a_name, 25, b_name, 1).await.unwrap().unwrap();
            let after = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_micros() as u64;
            let mut want = events.clone();
            want.push(Bytes::from(fork_event(a_name, 25)));
            assert!(read(&o).await == want, "B is not A's 25 and the fork event");
            // (a node serves an owner's events once the owner has told it they are
            // acknowledged, in the background, as A's above: before that a poll there is
            // empty, CI's "B reads 25 events" on an earlier change, the fork event, its owner's last append,
            // not yet told. `told` waits 500 ms at most, short of a loaded runner's turn)
            read_everywhere(c, b_name, &want).await;
            let mut r = cl.consumer_at(b_name, icecore_client::Cursor::new());
            let mut evs = vec![];
            while evs.len() < 26 {
                let got = r.poll(8 << 20).await.unwrap();
                assert!(!got.is_empty(), "B reads {} events", evs.len());
                evs.extend(got);
            }
            let fe = evs.iter().find(|e| e.seq == 25).unwrap();
            // (stamped while the fork ran, however long it took: between the two reads of the clock)
            assert!(
                (before..=after).contains(&fe.event_time_us),
                "the fork event's time {} is not between {before} and {after} µs",
                fe.event_time_us
            );
        });
    }

    /// Why: the walk's case in an earlier change's CI (run 47320982289): a fork attempt cut short, A's
    /// append, a claim of B, A's append again: every node reads A's acknowledged events.
    #[test]
    fn a_fork_cut_short_then_a_claim_leaves_a_read_everywhere() {
        use self::Step::*;
        let (rt, c) = shared();
        let steps = vec![
            Own,
            Fork(false, Some(19236)),
            AAppend,
            Claim,
            AAppend,
            Own,
            Claim,
            Claim,
        ];
        rt.block_on(walk(c, 3, steps)).unwrap();
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 48, failure_persistence: None, ..ProptestConfig::default() })]
        /// Why: what a fork promises (the model's invariants, above), whatever A's owner does
        /// meanwhile and wherever a fork attempt is cut short.
        #[test]
        fn forks_keep_the_models_invariants(at in 0u64..4, steps in prop::collection::vec(step(), 1..16)) {
            let (rt, c) = shared();
            rt.block_on(walk(c, at, steps))?;
        }
    }
}

/// The owner on a node against `OwnerRpc` (crates/models/src/owner_rpc.rs): a client claims
/// through any node, its node is killed or restarted, a request is given up on mid-flight, and
/// the client claims again through another node and sends again at the number it expected.
mod model_owner_rpc {
    use super::*;
    use icecore_client::owned::Owner;
    use std::collections::BTreeMap;

    #[derive(Clone, Debug)]
    enum Step {
        /// The client claims through node `n` (the model's `Claim`).
        Claim(usize),
        /// A rival claims through node `n` (`Rival`), which fences the client.
        Rival(usize),
        /// The client's next event (`Send`, `Serve`, `Commit`), or given up on after so many
        /// ms (`Lost`: it may still be stored).
        Append(Option<u64>),
        /// Node `n` killed, or the one down started again (`Crash`, `Restart`).
        Kill(usize),
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            2 => (0usize..3).prop_map(Step::Claim),
            1 => (0usize..3).prop_map(Step::Rival),
            6 => prop::option::weighted(0.2, 0u64..4).prop_map(Step::Append),
            2 => (0usize..4).prop_map(Step::Kill),
        ]
    }

    static CASE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

    async fn walk(c: &mut Cluster, steps: Vec<Step>) -> Result<(), TestCaseError> {
        let stream = format!(
            "rpc/{}",
            CASE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        let fail = |e: icecore_client::Error| TestCaseError::fail(format!("{e:#}"));
        let (mut epoch, mut down, mut n) = (0u64, None::<usize>, 0u64);
        // the client's owner, the events acknowledged to it, refused to it, and the one whose
        // outcome it does not know (its number and bytes)
        let mut client: Option<Owner> = None;
        let mut acked: BTreeMap<u64, Bytes> = BTreeMap::new();
        let mut refused: Vec<Bytes> = vec![];
        let mut unknown: Option<(u64, Bytes)> = None;
        let up = |down: Option<usize>, i: usize| Some(i) != down;
        for st in steps {
            match st {
                Step::Claim(i) | Step::Rival(i) if up(down, i) => {
                    epoch += 1;
                    let o = Owner::takeover_on(c.mc.clone(), i, &stream, epoch).await;
                    let o = o.map_err(fail)?;
                    // NoLostAck, OkIsAcked: the claim holds each acknowledged event at its number
                    let log: BTreeMap<u64, Bytes> = o
                        .read(0, u32::MAX)
                        .await
                        .map_err(fail)?
                        .into_iter()
                        .collect();
                    for (seq, p) in &acked {
                        prop_assert_eq!(log.get(seq), Some(p), "seq {} lost", seq);
                    }
                    // OnceOnly, RefusedNotAcked
                    let mut seen = std::collections::BTreeSet::new();
                    for p in log.values() {
                        prop_assert!(seen.insert(p.clone()), "{:?} stored twice", p);
                        prop_assert!(!refused.contains(p), "{:?} refused, and stored", p);
                    }
                    if matches!(st, Step::Rival(_)) {
                        // (its events are none of the client's: they take what the log holds)
                        acked = log;
                        continue;
                    }
                    // the claim's next number says whether the event in doubt was stored
                    // (rule `expect_seq`): at its number, or nowhere
                    if let Some((at, p)) = unknown.take() {
                        match log.get(&at) {
                            Some(q) if *q == p => {
                                acked.insert(at, p);
                            }
                            _ => prop_assert!(!log.values().any(|q| *q == p), "{:?} elsewhere", p),
                        }
                    }
                    acked = log;
                    client = Some(o);
                }
                Step::Append(giving_up) => {
                    let Some(o) = client.as_mut().filter(|_| unknown.is_none()) else {
                        continue;
                    };
                    n += 1;
                    let p = Bytes::from(format!("e{n}"));
                    let at = o.len();
                    let r = match giving_up {
                        Some(ms) => {
                            let events = [(n, &p[..])];
                            let append = o.append(&events);
                            match tokio::time::timeout(Duration::from_millis(ms), append).await {
                                Ok(r) => r,
                                Err(_) => {
                                    unknown = Some((at, p));
                                    client = None;
                                    continue;
                                }
                            }
                        }
                        None => o.append(&[(n, &p)]).await,
                    };
                    match r {
                        Ok(seq) => {
                            prop_assert_eq!(seq, at);
                            acked.insert(seq, p);
                        }
                        Err(e) if e.downcast_ref::<icecore_cluster::proto::Refused>().is_some() => {
                            refused.push(p);
                            client = None;
                        }
                        Err(_) => {
                            unknown = Some((at, p));
                            client = None;
                        }
                    }
                }
                Step::Kill(i) => {
                    if let Some(d) = down.take() {
                        c.nodes[d] = Node::open(c.cfgs[d].clone()).await.unwrap();
                        c.nodes[d].spawn_listeners().await.unwrap();
                    } else if i < 3 {
                        c.nodes[i].shutdown().await;
                        down = Some(i);
                    }
                }
                _ => {}
            }
        }
        if let Some(d) = down {
            c.nodes[d] = Node::open(c.cfgs[d].clone()).await.unwrap();
            c.nodes[d].spawn_listeners().await.unwrap();
        }
        Ok(())
    }

    /// Why: the model's counterexamples, each a rule of the coordinator's: a node holding no
    /// owner of the claim (restarted) answers `reclaim`, never serves (`no_resume`); a request
    /// given up on mid-flight is stored at its number or nowhere (`expect_seq`); a fenced
    /// client's event is refused and never stored (`fence`, `unknown_not_refused`).
    #[test]
    fn a_coordinator_restarted_or_given_up_on_loses_and_doubles_nothing() {
        use self::Step::*;
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let mut c = cluster().await;
            for steps in [
                vec![
                    Claim(0),
                    Append(None),
                    Kill(0),
                    Append(None),
                    Kill(0),
                    Claim(1),
                    Append(None),
                ],
                vec![Claim(1), Append(Some(0)), Claim(2), Append(None)],
                vec![
                    Claim(0),
                    Append(None),
                    Rival(1),
                    Append(None),
                    Claim(2),
                    Append(None),
                ],
                vec![
                    Claim(2),
                    Kill(1),
                    Append(Some(1)),
                    Kill(3),
                    Claim(0),
                    Append(None),
                ],
            ] {
                walk(&mut c, steps.clone())
                    .await
                    .unwrap_or_else(|e| panic!("{steps:?}: {e}"));
            }
            for n in &c.nodes {
                n.shutdown().await;
            }
        });
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 16, ..ProptestConfig::default() })]
        #[test]
        fn owners_on_nodes_keep_the_models_invariants(steps in prop::collection::vec(step(), 1..20)) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let mut c = cluster().await;
                let r = walk(&mut c, steps).await;
                for n in &c.nodes { n.shutdown().await; }
                r
            })?;
        }
    }
}
