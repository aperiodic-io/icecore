//! A node of a cluster (`Node`): the local node (`icecore_node::node::LocalNode`, reached by
//! name through `Node::local`) and what the cluster adds through its hooks (`ext::Ext`, the
//! seam: the design notes §6.3): placement,
//! replication and repair, hand-off and replacement, the control plane, tenants, rates and
//! the archive.

use crate::consensus::Consensus;
use crate::control::{KeyLease, Plane, Presented, Scope};
use crate::metrics::{Histogram, SECONDS};
use crate::proto::*;
use crate::rpc::{Out, RpcClient};
use crate::store::{Cursor, FLOORS, Recovery, floors_in};
use crate::transport::Addr;
use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
pub use icecore_node::node::*;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

mod peer;

mod replicate;

use peer::Peer;

/// The cluster's nodes as this node goes by them (the Placement model in crates/models/src/mesh_b.rs): the list of its
/// config (version 0), or the newest it adopted (`Node::adopt`), kept in streams.redb
/// (`Db::placement`).
struct Members {
    version: u64,
    /// How the list places streams: its own word, or the config's for the config's list.
    rules: Rules,
    /// Every node of the list, this one included if it is in it.
    nodes: Vec<Member>,
    /// This node's failure domain in the list (its config's, if the list leaves it out).
    domain: String,
    /// The node is in the list. One that is not holds no stream, and hands off what it has.
    member: bool,
    peers: Vec<Arc<Peer>>,
    /// True when every member holds every stream (distinct domains and every copy count >= len).
    all_hold: bool,
}

/// The list a node adopted, and whether it has handed off every stream the list took from it
/// (until then a restart looks for them again): streams.redb's placement (`Db::placement`), and
/// before streams.redb 11 `<data_dir>/placement.json`, of the same format.
#[derive(Serialize, Deserialize)]
struct PlacementFile {
    format: u8,
    version: u64,
    nodes: Vec<Member>,
    #[serde(flatten)]
    rules: Rules,
    handed_off: bool,
    /// The lists the node went by since it last settled (handed off and followed every peer),
    /// before this one: a node new to an owned stream by one of them takes its earlier nodes'
    /// copies before it promises (`Node::pull_copies`; crates/models/src/owned.rs, OwnedLists
    /// rules `gained_refuses`, `settle_pulls`).
    since: Vec<Listed>,
}

/// A list a node went by (`PlacementFile::since`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Listed {
    /// 0: its config's, which an operator's list never was (a record of format 3 reads as
    /// one): it places nothing (Placement rule `config_unsettled`).
    #[serde(default)]
    version: u64,
    nodes: Vec<Member>,
    #[serde(flatten)]
    rules: Rules,
}

/// 3: the lists since the node last settled (`since`). 4: each of them says its version
/// (`Listed::version`); one of format 3 (the N-1 release's) reads as its config's. 2 (no
/// `since`) is refused by name.
const PLACEMENT_FORMAT: u8 = 4;
const PLACEMENT_OLDEST: u8 = 3;

/// A hand-off's peer that did not answer (`Node::waits`).
#[derive(Debug)]
struct PeerFailed(u32);

impl std::fmt::Display for PeerFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "node {}", self.0)
    }
}

/// The nodes of a mask (a bit per id), and the mask of nodes (an id of 32 or more is no
/// node's: `peers_of`).
fn ids(mask: u32) -> Vec<u32> {
    (0..32).filter(|id| mask & (1 << id) != 0).collect()
}

fn mask(ids: &[u32]) -> u32 {
    ids.iter()
        .filter(|&&id| id < 32)
        .fold(0, |m, id| m | 1 << id)
}

/// The nodes a node's settle waits for (`Node::waits`, the Placement answer's `waits`): none
/// once settled; else those its repair pass and its hand-off did not hear, the peer
/// `peers_go_by` waited for, and itself till it looked. (A peer both passes wait for is named
/// once.)
fn waits_of(
    settled: bool,
    looked: bool,
    me: u32,
    repair: u32,
    hand_off: u32,
    settle: Option<u32>,
) -> u32 {
    let others: Vec<u32> = settle.into_iter().chain((!looked).then_some(me)).collect();
    match settled {
        true => 0,
        false => repair | hand_off | mask(&others),
    }
}

/// What a stream's hand-off waits for (`Node::hand_off`): nothing once done; the peer that
/// did not answer; else the node itself (not yet, or anything else).
fn hand_off_waits(done: &Result<bool>, me: u32) -> u32 {
    match done {
        Ok(true) => 0,
        Err(e) => e
            .downcast_ref::<PeerFailed>()
            .map_or(mask(&[me]), |p| mask(&[p.0])),
        Ok(false) => mask(&[me]),
    }
}

/// Batches a node asks about at once when it hands a stream off (`Control::Lacks`).
const HAND_OFF_PAGE: usize = 4096;

/// Batches a node hands over at once (it holds that many in memory, of up to a megabyte each).
const HAND_OFF_AT_ONCE: usize = 64;

/// What the controller's probes heard of a peer (`Node::probe`).
#[derive(Clone, Copy, Debug)]
struct Heard {
    /// Its last answer (the node's start, if none).
    at: Instant,
    /// The list it goes by (`rank`), and whether it has settled under it, as it last said.
    list: (u64, u64),
    settled: bool,
    /// The nodes its settle waits for, as it last said (a bit per id).
    waits: u32,
    /// Probes in a row it did not answer.
    missed: u32,
}

/// The node the control plane's leader `me` replaces now, of the list `nodes` it goes by
/// (`list`: its `rank`), if one (the Replace model in crates/models/src/mesh_b.rs, Look). A node is gone once it missed
/// the last `MISSES` probes and its last answer (`heard`; the leader's start if none) is
/// older than `grace`. Each rule is the model's:
/// - One: exactly one node of the list is gone. Two at once is no single node down, and
///   moving a stream off two of its nodes at once leaves it on one.
/// - Settle: every other answered the last probe, goes by this list, and has settled under it (followed every
///   peer and handed off), so no node of the next list learns of two nodes leaving at once.
///   Or it waits only for the node gone (rule `waits`, `MC_replace_dies_unsettled`): one killed
///   before the others settled holds them unsettled until it is replaced.
/// - Floor: the nodes left are in as many failure domains as a stream is on.
#[allow(clippy::too_many_arguments)]
fn replacement(
    me: u32,
    nodes: &[Member],
    rules: &Rules,
    list: (u64, u64),
    heard: &HashMap<u32, Heard>,
    since: Instant,
    now: Instant,
    grace: Duration,
) -> Option<u32> {
    let gone =
        |h: &Heard| h.missed >= MISSES && now.saturating_duration_since(h.at.max(since)) > grace;
    let others = || nodes.iter().map(|n| n.id).filter(move |&id| id != me);
    let gone: Vec<u32> = others()
        .filter(|id| heard.get(id).is_some_and(gone))
        .collect();
    let &[x] = &gone[..] else {
        return None;
    };
    let ready = |id| {
        heard
            .get(&id)
            .is_some_and(|h| h.missed == 0 && settles(h, list, x))
    };
    let need = rules.copies.values().chain([&rules.target_copies]).max();
    let left: BTreeSet<&str> = nodes
        .iter()
        .filter(|n| n.id != x)
        .map(|n| &*n.domain)
        .collect();
    let floor = left.len() >= *need.unwrap_or(&0) as usize;
    (others().filter(|&id| id != x).all(ready) && floor).then_some(x)
}

/// Whether a node goes by `list` and has settled under it, or waits only for node `x` (Replace
/// Settle and rule `waits`, `MC_replace_dies_unsettled`): of each other node as the leader
/// last heard it, and of the leader itself (`Node::replace`).
fn settles(h: &Heard, list: (u64, u64), x: u32) -> bool {
    let waits_x = h.waits != 0 && h.waits & !(1 << x) == 0;
    h.list == list && (h.settled || waits_x)
}

/// Whether node `me` decides a replacement now (the Replace model, Look's `l`): it leads the control
/// plane, goes by a list an operator gave (version 0 is each node's own config, which nothing
/// checks), and is in it. Whether it settled, or waits only for the node gone, is
/// `replacement`'s Settle.
fn decides(version: u64, member: bool, leader: Option<u64>, me: u32) -> bool {
    version > 0 && member && leader == Some(me as u64)
}

/// The order of two lists of nodes: the higher version is newer; of two lists an operator
/// gave one version, every node takes the same one.
fn rank(version: u64, nodes: &[Member], rules: &Rules) -> (u64, u64) {
    let mut nodes: Vec<&Member> = nodes.iter().collect();
    nodes.sort_by_key(|n| n.id);
    let bytes = serde_json::to_vec(&(nodes, rules)).unwrap_or_default();
    (version, xxhash_rust::xxh3::xxh3_64(&bytes))
}

/// Which list a node goes by, as `config_agrees` compares two: its version, and its nodes' ids
/// and failure domains and its rules. Not their addresses: a node's config list names itself
/// with none, and two nodes of one config list must compare the same.
fn list_key(version: u64, nodes: &[Member], rules: &Rules) -> (u64, u64) {
    let mut ids: Vec<(u32, &str)> = nodes.iter().map(|n| (n.id, &*n.domain)).collect();
    ids.sort();
    let bytes = serde_json::to_vec(&(ids, rules)).unwrap_or_default();
    (version, xxhash_rust::xxh3::xxh3_64(&bytes))
}

/// Whether the lists a node heard (`heard`, by `list_key`) agree with its own (`mine`) on its
/// config's list of `nodes` (`Node::config_agrees`): none is another, and a majority of the
/// nodes, the node itself among them, go by it.
fn list_agrees(mine: (u64, u64), heard: &[(u64, u64)], nodes: usize) -> bool {
    let same = 1 + heard.iter().filter(|&&l| l == mine).count();
    heard.iter().all(|&l| l == mine) && 2 * same > nodes
}

/// A node `id` that goes from the list `old` to `new` (nodes, rules) is given no stream it
/// did not hold: it need not look through its peers' logs for one (`Node::adopt_list`).
/// True when the new list leaves the node out (it holds no stream), and when it only adds
/// nodes to a list the node was in and places streams the same way: a node added takes
/// streams and moves none between the others (`placement::props`). False whenever unsure.
fn gains_none(id: u32, old: (&[Member], &Rules), new: (&[Member], &Rules)) -> bool {
    let kept = |o: &Member| new.0.iter().any(|n| n.id == o.id && n.domain == o.domain);
    let was_in = old.0.iter().any(|n| n.id == id);
    let grown = old.1 == new.1 && was_in && old.0.iter().all(kept);
    !new.0.iter().any(|n| n.id == id) || grown
}

/// The node's peers in a list of nodes (itself left out), dialled as its config says: TLS is
/// all or nothing on a node. A peer the node already has keeps its connection.
fn peers_of(cfg: &NodeConfig, nodes: &[Member], have: &[Arc<Peer>]) -> Result<Vec<Arc<Peer>>> {
    anyhow::ensure!(nodes.len() <= 32, "more than 32 nodes");
    let ca = cfg.tls.as_ref().and_then(|t| t.ca.as_deref());
    let mut peers: Vec<Arc<Peer>> = Vec::new();
    for p in nodes {
        anyhow::ensure!(p.id < 32, "bad node id {}", p.id);
        anyhow::ensure!(
            nodes.iter().filter(|n| n.id == p.id).count() == 1,
            "node id {} is given twice",
            p.id
        );
        if p.id == cfg.id {
            continue;
        }
        let addr: Addr = p.addr.parse()?;
        anyhow::ensure!(
            addr.is_tls() == cfg.tls.is_some(),
            "peer {} is {addr}, and this node {}: both use TLS or neither",
            p.id,
            if cfg.tls.is_some() {
                "serves TLS"
            } else {
                "has no `tls`"
            }
        );
        anyhow::ensure!(
            !addr.is_tls() || ca.is_some(),
            "`tls.ca` is needed to dial peers"
        );
        let old = have.iter().find(|h| h.cfg == *p);
        peers.push(old.cloned().unwrap_or_else(|| {
            Arc::new(Peer {
                cfg: p.clone(),
                addr,
                link: Default::default(),
                connecting: Default::default(),
                down_until: Default::default(),
                speaks: Default::default(),
                replicate: Histogram::new(SECONDS),
                fetched_bytes: AtomicU64::new(0),
                waiting: Default::default(),
            })
        }));
    }
    Ok(peers)
}

/// Refuses a `placement.json`: a node of a release before streams.redb 11 kept its adopted list
/// there, which the release before this one carried into streams.redb. Started without it, the
/// node would go by its config's list.
fn no_placement_file(cfg: &NodeConfig) -> Result<()> {
    let file = cfg.data_dir.join("placement.json");
    anyhow::ensure!(
        !file.try_exists().context("placement.json")?,
        "{}: the list of nodes of a node before streams.redb 11, which this release does not \
         carry: start the node once with the release before this one, which carries it into \
         streams.redb, then with this one",
        file.display()
    );
    Ok(())
}

/// A list the node adopted (`PlacementFile`), whether it has handed off every stream the list
/// took from it, and the lists it went by since it last settled.
fn decode_placement(cfg: &NodeConfig, b: &[u8]) -> Result<(Members, bool, Vec<Listed>)> {
    // the format first: a list of another format need not have this one's fields
    #[derive(Deserialize)]
    struct Format {
        format: u8,
    }
    let f: Format = serde_json::from_slice(b)?;
    anyhow::ensure!(
        (PLACEMENT_OLDEST..=PLACEMENT_FORMAT).contains(&f.format),
        "the placement has format {}: this node reads {PLACEMENT_OLDEST} to {PLACEMENT_FORMAT}{}",
        f.format,
        match f.format < PLACEMENT_OLDEST {
            true =>
                " (a release before the lists since a node settled wrote it: start the \
                     node with a release that reads it, which writes it again, or restore it)",
            false => "",
        }
    );
    let f: PlacementFile = serde_json::from_slice(b)?;
    let m = Members::new(cfg, f.version, f.nodes, f.rules, &[])?;
    Ok((m, f.handed_off, f.since))
}

/// The nodes of `stream` by a list of `nodes` placing streams by `rules`, in the order a request
/// for it tries them (`placement::nodes_of`; the Placement model in crates/models/src/mesh_b.rs):
/// as many as its class's `copies`, else `target_copies`. Of the list a node goes by
/// (`Node::nodes_of`), and of a list it went by before (`pull_copies`).
fn placed_by(stream: &str, nodes: &[Member], rules: &Rules) -> Vec<u32> {
    let nodes: Vec<(u32, &str)> = (nodes.iter()).map(|n| (n.id, n.domain.as_str())).collect();
    let copies = class_of(&rules.copies, stream).map(|(_, c)| *c);
    crate::placement::nodes_of(
        stream,
        &nodes,
        copies.unwrap_or(rules.target_copies) as usize,
    )
}

/// The list the node last adopted (in streams.redb, `Db::placement`), else its config's (itself
/// and its peers), whether it has handed off every stream the list took from it, and the lists
/// since it last settled. A placement.json is refused (`no_placement_file`: `icecore-node
/// backup` opens the local node alone, past `Node::open`'s check).
fn members_of(local: &LocalNode) -> Result<(Members, bool, Vec<Listed>)> {
    let cfg = &local.cfg;
    no_placement_file(cfg)?;
    if let Some(b) = local.store.db().placement()? {
        return decode_placement(cfg, &b).context("the placement in streams.redb");
    }
    let me = Member {
        id: cfg.id,
        domain: cfg.domain.clone(),
        addr: String::new(),
    };
    let nodes = std::iter::once(me)
        .chain(cfg.peers.iter().cloned())
        .collect();
    Ok((Members::new(cfg, 0, nodes, cfg.rules(), &[])?, true, vec![]))
}

/// Why an export of this stopped node (`icecore-node backup`, which a Community node restores)
/// would hold less than the cluster: a list that does not give it every stream (`all_hold`),
/// or a log with a gap repair has not filled. None: it holds every stream whole
/// (`props_export`, features/import.feature).
pub fn short_export(local: &LocalNode) -> Result<Option<String>> {
    if !members_of(local)?.0.all_hold {
        return Ok(Some(
            "the list of nodes does not give this node every stream: give the nodes one with as \
             many copies as nodes, and let it settle"
                .into(),
        ));
    }
    let frontiers = local.store.frontiers(None).into_iter();
    let gaps: Vec<_> = frontiers.filter(|f| f.contiguous < f.high).collect();
    Ok(gaps.first().map(|f| {
        format!(
            "{} logs hold batches past a gap repair has not filled (stream {:?}, writer {:?}): \
             let repair run",
            gaps.len(),
            f.log.stream,
            f.log.writer
        )
    }))
}

/// True when this node is a member, every member is in a distinct failure domain, and every
/// stream's target copy count is at least the cluster size, so every member holds every stream.
fn all_hold(me: bool, nodes: &[Member], rules: &Rules) -> bool {
    if !me
        || nodes.len() > rules.target_copies as usize
        || rules.copies.values().any(|&c| (c as usize) < nodes.len())
    {
        return false;
    }
    let mut seen: Vec<&str> = Vec::with_capacity(nodes.len());
    for n in nodes {
        if seen.contains(&n.domain.as_str()) {
            return false;
        }
        seen.push(&n.domain);
    }
    true
}

impl Members {
    fn new(
        cfg: &NodeConfig,
        version: u64,
        nodes: Vec<Member>,
        rules: Rules,
        have: &[Arc<Peer>],
    ) -> Result<Members> {
        anyhow::ensure!(
            rules.scheme == PLACEMENT_SCHEME,
            "placement scheme {}: this node knows scheme {PLACEMENT_SCHEME}",
            rules.scheme
        );
        let none = rules.target_copies == 0 || rules.copies.values().any(|&c| c == 0);
        anyhow::ensure!(!none, "a stream on no node: 0 copies");
        let me = nodes.iter().find(|n| n.id == cfg.id);
        let all_hold = all_hold(me.is_some(), &nodes, &rules);
        Ok(Members {
            version,
            rules,
            domain: me.map_or(&cfg.domain, |n| &n.domain).clone(),
            member: me.is_some(),
            peers: peers_of(cfg, &nodes, have)?,
            nodes,
            all_hold,
        })
    }
}

/// The sequences of a log a peer acknowledged by replicate, under the incarnation this node
/// knew it by when it sent them (RepairSkip, crates/models/src/repairskip.rs): disjoint runs,
/// merged as acks land, in any order (an append's fan-out answers after the append, its replies
/// out of order). Only a run with no hole says the peer holds it (`contiguous_acks`);
/// acknowledgements of another incarnation start it again (`ack_carries_incarnation`: this
/// node's belief at the send is learned from the peer, `Store::peer`, so it is never newer than
/// the incarnation that took the batch).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Acked {
    inc: u64,
    /// `(lo, hi)`: sorted, neither overlapping nor touching.
    runs: Vec<(u64, u64)>,
}

/// The runs an `Acked` keeps (the lowest goes first past it): a hole that stays (a reply lost)
/// splits a log in two, and replies out of order open a few for as long as they are on the way.
const ACKED_RUNS: usize = 16;

/// The batches a repair pass sends a peer again at most (`Node::resend_unconfirmed`): the rest
/// wait for the next pass.
const RESEND_BATCHES: usize = 256;

/// The contested batches a repair pass tries to settle at most (`Node::settle_contested`).
const CONTESTED_PER_PASS: usize = 16;

impl Acked {
    /// The peer, at `inc`, acknowledged `first..end`.
    pub fn record(&mut self, inc: u64, first: u64, end: u64) {
        if self.inc != inc {
            *self = Acked { inc, runs: vec![] };
        }
        let (mut lo, mut hi) = (first, end);
        self.runs.retain(|&(a, b)| {
            let apart = b < lo || a > hi;
            if !apart {
                (lo, hi) = (lo.min(a), hi.max(b));
            }
            apart
        });
        let at = self.runs.partition_point(|r| r.0 < lo);
        self.runs.insert(at, (lo, hi));
        // Limitation: the lowest run goes past ACKED_RUNS, by holes repair names anyway (the
        // newest acks stay; a log named again is the safe side)
        if self.runs.len() > ACKED_RUNS {
            self.runs.remove(0);
        }
    }

    /// Whether the peer, at `inc`, holds every sequence of `lo..hi` (`reset_on_restart`: an
    /// incarnation of the peer other than the one acknowledged says nothing).
    pub fn covers(&self, inc: u64, lo: u64, hi: u64) -> bool {
        self.inc == inc && self.runs.iter().any(|&(a, b)| a <= lo && hi <= b)
    }
}

/// A log's batches a peer has not confirmed: first sequence -> (end, identity, peers' bits,
/// whether the append's attempts at them are over, whether it was acknowledged).
type Unconfirmed = BTreeMap<u64, (u64, u64, u32, bool, bool)>;

/// The ids of the nodes that may count the rate `key` names, in the order they are tried
/// (crates/models/src/rate.rs, `shared_order`): the list's, sorted and turned by the key, the
/// same at every node that goes by the list.
fn rate_order(nodes: &[Member], key: &str) -> Vec<u32> {
    let mut ids: Vec<u32> = nodes.iter().map(|n| n.id).collect();
    ids.sort_unstable();
    if !ids.is_empty() {
        let first = crate::control::digest(key.as_bytes())[0] as usize % ids.len();
        ids.rotate_left(first);
    }
    ids
}

/// A node of a cluster: the local node (`local`) and what the cluster adds. No `Deref` to it:
/// each call down names `local` (§6.3).
pub struct Node {
    pub local: Arc<LocalNode>,
    /// What the node's entitlement file allows (`NodeConfig::entitlement`).
    entitlement: Option<crate::entitlement::Entitlement>,
    /// The off-site archive of this node's log, and its cold tier (`NodeConfig::object_store`).
    pub archive: Option<crate::archive::Archive>,
    /// Requests for a stream this node does not hold, passed to one of the stream's nodes.
    forwarded: AtomicU64,
    /// The connection to each node that carries one client connection's relayed feeds
    /// (`relay_link`), by the client's connection (its meter) and the node.
    relays: parking_lot::Mutex<HashMap<(usize, u32), RelaySlot>>,
    /// Audit records this node appended to their streams as the control plane's leader.
    audited: AtomicU64,
    /// Terms of the control plane's log this node's audit drain saw it lead: counted before
    /// it appends in one, so a node that reads 0 here appended no audit record.
    terms_led: AtomicU64,
    /// Audit records the store refused for good, which this node dropped (`drain_audit`).
    audit_dropped: AtomicU64,
    /// The rates this node counts for the cluster, by key (`admit_rate`). Limitation: one
    /// counter for each key ever asked, kept: bounded by the tenants and tokens, a key a node.
    rates: parking_lot::Mutex<HashMap<String, Arc<Limiter>>>,
    /// The node's copy of the control plane's state, and the log that keeps it (`cfg.control`;
    /// opened with the listeners, since it speaks to the peers).
    pub(crate) plane: Arc<Plane>,
    consensus: std::sync::OnceLock<Arc<Consensus>>,
    /// The list of nodes the node goes by (`adopt` replaces it; `adopting` orders them).
    members: parking_lot::RwLock<Arc<Members>>,
    /// (tokio's: its holder writes the placement (streams.redb), and a waiter waits off its
    /// worker, which a stalled disk held as long: an earlier change)
    adopting: tokio::sync::Mutex<()>,
    /// Streams the node holds and is no longer a node of: handed off, then given up
    /// (`hand_off`). `look`: the list changed, or the node started before it had handed all of
    /// them off, and its streams are looked through for them.
    leaving: parking_lot::Mutex<BTreeSet<String>>,
    look: std::sync::atomic::AtomicBool,
    /// The placement says every stream the list took from the node is handed off.
    handed_off: std::sync::atomic::AtomicBool,
    /// A repair pass has followed every peer's log under this list with no error: what the
    /// list gave the node is fetched (as far as its peers held it then).
    followed: std::sync::atomic::AtomicBool,
    /// The lists the node went by since it last settled, before the one it goes by
    /// (`PlacementFile::since`).
    since: parking_lot::Mutex<Vec<Listed>>,
    /// It asked its peers' lists since it started (`Node::look`).
    looked: std::sync::atomic::AtomicBool,
    /// The list each peer said it goes by at this node's last ask (`Node::repair_peer`), by
    /// `list_key`; a peer that did not answer is not here (`Node::config_agrees`).
    peer_lists: parking_lot::Mutex<HashMap<u32, (u64, u64)>>,
    /// The peers of the lists since the node settled that its own list leaves out
    /// (`Node::fan_also`), kept so each append does not dial them anew.
    old_peers: parking_lot::Mutex<Vec<Arc<Peer>>>,
    /// It said in its log that it hears no node of its config's list (`Node::repair_pass`).
    said_alone: std::sync::atomic::AtomicBool,
    /// It heard its config's list agree since it started (`Node::config_agrees`; the model's
    /// `agreed`): it is no joiner, and answers by that list with its nodes down.
    agreed: std::sync::atomic::AtomicBool,
    /// When a read last asked the peers' lists again (`Node::look`): once a down mark's time.
    reasked: tokio::sync::Mutex<Option<std::time::Instant>>,
    /// The peer the node's settle last waited for (`icecore_settle_waits_for`).
    settle_waits: parking_lot::Mutex<Option<u32>>,
    /// The nodes its last repair pass and its last hand-off waited for (a bit per id: peers
    /// that did not answer, itself for anything else; `Node::waits`).
    repair_waits: std::sync::atomic::AtomicU32,
    hand_off_waits: std::sync::atomic::AtomicU32,
    /// Streams the node gave up after handing them off.
    released: AtomicU64,
    /// What the controller's probes heard of each peer (`Node::probe`).
    heard: parking_lot::Mutex<HashMap<u32, Heard>>,
    /// Nodes this node, as the control plane's leader, replaced.
    replaced: AtomicU64,
    repair_lock: tokio::sync::Mutex<()>,
    /// Batches this node accepted that a peer it sent them to has not confirmed, by log and
    /// first sequence: (end sequence, checksum, the peers' bits). A peer confirms by repair's
    /// inventory of its log (`confirm`). By log in order: a pass re-sends from it log by log
    /// (`resend_unconfirmed`), and a hash map's order differed from one run to the next.
    /// Limitation: an entry a batch while a peer is down (~50 bytes); a count per log if long
    /// outages at high batch rates make that matter
    under: parking_lot::Mutex<BTreeMap<LogId, Unconfirmed>>,
    /// Bytes of the batches whose copies go on after their ack (`append_timed`), at most
    /// `inflight_bytes`: with no room, an append waits for its copies before its ack.
    tail: Arc<tokio::sync::Semaphore>,
    /// What each peer acknowledged of a log, by replicate (`Acked`): what a peer's repair
    /// need not be told of (crates/models/src/repairskip.rs). Limitation: an entry a log this node
    /// sent a batch of since it started, both peers' in it; dropped with `under`'s logs in
    /// `forget_gone` if logs that go idle make it grow.
    acked: parking_lot::Mutex<HashMap<LogId, Vec<(u32, Acked)>>>,
    /// Streams this node gave up (`Store::release`), in its `asker`.
    gave_up: AtomicU64,
    /// Batches a repair pass sent a peer again (`resend_unconfirmed`,
    /// `icecore_repair_resent_total`).
    resent: AtomicU64,
    /// Where the next repair pass starts in the contested set (`settle_contested`).
    contested_from: AtomicUsize,
    /// Each peer's `asker`, as its last inventory request said (`Node::asker_of`).
    askers: parking_lot::Mutex<HashMap<u32, u64>>,
}

impl Node {
    /// `Consensus::diagnosis`, and what `icecore_control_confirm_age_seconds` is read from
    /// (the last question a leader answered, or the node's start): None without a control plane.
    pub fn control_diagnosis(&self) -> Option<String> {
        let asked = self.plane.asked().map(|at| crate::clock::tokio_now() - at);
        let started = crate::clock::elapsed(self.local.started);
        let said = |c: &Arc<Consensus>| c.diagnosis();
        let said = self.consensus.get().map(said);
        said.map(|c| format!("{c} confirmed {asked:?} ago, started {started:?} ago"))
    }
}


/// the Audit model's Drain: the drains of the records a pass stored (`Node::drain_audit`), each
/// once its append was acknowledged. Err: the first not drained, and why.
async fn propose_drains(c: &Consensus, stored: Vec<(String, u64)>) -> Result<()> {
    let mut first = None;
    for (tenant, seq) in stored {
        // (a drain is never refused: it applies to a record that is gone too)
        let drained = crate::control::Command::Drained { tenant, seq };
        let drained = c
            .propose(drained)
            .await
            .and_then(|r| r.map_err(anyhow::Error::msg));
        if let Err(e) = drained {
            first.get_or_insert(e);
        }
    }
    first.map_or(Ok(()), Err)
}

/// How often the control plane's leader looks for audit records to append (`drain_audit`).
const AUDIT_MS: u64 = 250;

/// One page of a list from the pages its nodes gave, each a node's first names in order and
/// whether it has more: the names every node is known to have named or not, in order, at most
/// `limit`, and whether there are more. A node that has more has said nothing of the names
/// after its last, so the page ends at the first such last name: paging from there asks it
/// again, and no name is passed over or given twice.
fn merge_pages(pages: Vec<(Vec<String>, bool)>, limit: usize) -> (Vec<String>, bool) {
    let known_to = (pages.iter().filter(|p| p.1))
        .filter_map(|p| p.0.last())
        .min()
        .cloned();
    let names: std::collections::BTreeSet<String> = (pages.into_iter())
        .flat_map(|p| p.0)
        .filter(|n| known_to.as_ref().is_none_or(|k| n <= k))
        .collect();
    let more = known_to.is_some() || names.len() > limit;
    (names.into_iter().take(limit).collect(), more)
}

/// Logs an inventory page names: a page is served, and read, on the thread that serves appends,
/// with no break, and its work is a frontier per log it names, so it names few (at 50k streams a
/// page of 16k records named 16k logs and held appends back:
/// `an_inventory_page_is_short_and_the_pages_name_every_log`).
/// Limitation: more round trips for a node far behind; a page of its own off the runtime if that
/// catch-up shows.
const INVENTORY_PAGE: usize = 256;

/// Logs a page names on a node of at most this many streams, where a page of
/// `INVENTORY_RECORDS` names each of them once: cut at 256, a page names ~256 logs of ~300
/// records at 1k streams, a frontier per record, where 16k-record pages had named ~1k, and 1k
/// streams lost ~11% of their throughput
/// (`an_inventory_of_1k_streams_names_each_once_not_a_frontier_per_record`). On a node of more,
/// a page this long saves nothing and stalls longer (p99 at 10k and 50k streams).
const INVENTORY_FEW: usize = 1024;

/// Records of a peer's log per inventory request.
const INVENTORY_RECORDS: u32 = 16 << 10;

/// One request to a peer and its answer, for the control plane's log.
struct PeerWire(std::sync::Weak<Node>);

impl crate::consensus::Wire for PeerWire {
    fn send(
        &self,
        to: u64,
        msg: Bytes,
        within: Option<Duration>,
    ) -> futures::future::BoxFuture<'static, Result<Bytes>> {
        let node = self.0.upgrade();
        Box::pin(async move {
            let node = node.context("the node is gone")?;
            let peer = (node.members().peers.iter())
                .find(|p| p.cfg.id as u64 == to)
                .cloned();
            let peer = peer.context("no such peer")?;
            // (never one a frame cannot carry: its receiver would drop the connection, and
            // replication's requests on it)
            let fits = msg.len() + 64 <= crate::proto::MAX_FRAME_BYTES;
            anyhow::ensure!(fits, "{} bytes do not fit a frame", msg.len());
            let f = node.peer_raw_within(&peer, Kind::Raft, msg, within).await?;
            anyhow::ensure!(f.kind == Kind::Raft, "{}", String::from_utf8_lossy(&f.body));
            Ok(f.body)
        })
    }
}

impl Node {
    pub async fn open(cfg: NodeConfig) -> Result<Arc<Node>> {
        Self::open_with(cfg, Arc::default()).await
    }

    /// `open`, saying in `rec` how far its recovery is (and in the log, as it goes).
    pub async fn open_with(cfg: NodeConfig, rec: Arc<Recovery>) -> Result<Arc<Node>> {
        let enterprise = cfg!(feature = "enterprise");
        // (before anything is written: what the local node checks first, then the cluster's
        // config and files, read only)
        edition(&cfg, enterprise)?;
        // (the store's passes are the archive's: the first fresh node of each stream puts it)
        let mut archive = (cfg.object_store.as_ref())
            .map(crate::archive::Archive::open)
            .transpose()?;
        #[cfg(feature = "export")]
        anyhow::ensure!(
            cfg.export.is_none() || archive.is_some() || cfg.peers.is_empty(),
            "export on a cluster: its streams' exporters are their archivers, by the \
             object_store's heartbeats; set object_store"
        );
        // TLS is all or nothing on a node: it serves it and dials every peer with it, checked
        // against a CA; a mix would send the peers' token and the events in the clear one way
        let ca = cfg.tls.as_ref().and_then(|t| t.ca.as_deref());
        if let Some(ca) = ca {
            crate::transport::trust(ca)?;
        }
        for p in &cfg.peers {
            anyhow::ensure!(p.id != cfg.id, "bad peer id {}", p.id);
        }
        no_placement_file(&cfg)?;
        let local = LocalNode::open_with(cfg, rec, enterprise).await?;
        if let Some(a) = archive.as_mut() {
            a.share(
                local
                    .uploader
                    .as_ref()
                    .and_then(|u| u.packer.uploads.clone()),
            );
        }
        // (a node that holds nothing and adopted no list has no list it could be stale on to
        // answer by: it looked; one that restarts with what it held asks its peers first,
        // `restart_looks`. Its config's list naming streams it lacks is a joiner's window,
        // MC_move_join, closed by a read that says its list's version)
        let fresh =
            local.store.db().placement()?.is_none() && local.store.frontiers(None).is_empty();
        let (members, handed_off, since) = members_of(&local)?;
        // the deletes the log still holds: their chunks in the archive, by the pass that looks
        // at everything first
        let deletes = match archive.is_some() {
            true => local.store.deletes()?,
            false => vec![],
        };
        let node = Arc::new(Node {
            entitlement: (local.cfg.entitlement.as_ref())
                .map(crate::entitlement::Entitlement::open)
                .transpose()?,
            archive,
            forwarded: AtomicU64::new(0),
            relays: Default::default(),
            audited: AtomicU64::new(0),
            terms_led: AtomicU64::new(0),
            audit_dropped: AtomicU64::new(0),
            rates: Default::default(),
            plane: Default::default(),
            consensus: Default::default(),
            members: parking_lot::RwLock::new(Arc::new(members)),
            since: parking_lot::Mutex::new(since),
            adopting: Default::default(),
            leaving: Default::default(),
            look: std::sync::atomic::AtomicBool::new(!handed_off),
            handed_off: std::sync::atomic::AtomicBool::new(handed_off),
            followed: std::sync::atomic::AtomicBool::new(handed_off),
            looked: std::sync::atomic::AtomicBool::new(fresh),
            peer_lists: Default::default(),
            old_peers: Default::default(),
            said_alone: Default::default(),
            agreed: Default::default(),
            reasked: Default::default(),
            settle_waits: parking_lot::Mutex::new(None),
            repair_waits: std::sync::atomic::AtomicU32::new(0),
            hand_off_waits: std::sync::atomic::AtomicU32::new(0),
            released: AtomicU64::new(0),
            heard: Default::default(),
            replaced: AtomicU64::new(0),
            repair_lock: Default::default(),
            under: Default::default(),
            tail: Arc::new(tokio::sync::Semaphore::new(
                (local.cfg.inflight_bytes).min(tokio::sync::Semaphore::MAX_PERMITS),
            )),
            acked: Default::default(),
            gave_up: AtomicU64::new(0),
            resent: AtomicU64::new(0),
            contested_from: AtomicUsize::new(0),
            askers: Default::default(),
            local,
        });
        let ext: std::sync::Weak<dyn ext::Ext> = Arc::downgrade(&node) as _;
        let _ = node.local.ext.set(ext);
        // a list adopted and not yet followed to the end (the node stopped on the way): its
        // peers' logs are followed from their start again, as when it was adopted
        if !handed_off {
            node.local.store.forget_peers();
        }
        if let Some(a) = &node.archive {
            // (counted from this start: one that was followed before is done with at the first
            // look at everything)
            let started = crate::store::now_ms();
            for (stream, _, at) in &deletes {
                a.note_deleted(stream, (*at).max(started));
            }
        }
        // the entitlement file is read again every `reload_ms`, while the node is open
        if let Some(every) = node.local.cfg.entitlement.as_ref().map(|e| e.reload_ms) {
            let weak = Arc::downgrade(&node);
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(every.max(10))).await;
                    let Some(n) = weak.upgrade() else { break };
                    n.entitlement.iter().for_each(|e| e.reload());
                }
            });
        }
        // a cluster's export follows the archive: a stream's archiver exports it, to its
        // tenant's table (a node alone exports to its one table, as a Core node does)
        #[cfg(feature = "export")]
        if let Some(x) = &node.local.exporter
            && !node.local.cfg.peers.is_empty()
        {
            let weak = Arc::downgrade(&node);
            let route = move |s: &str| weak.upgrade()?.export_route(s);
            _ = x.route.set(Box::new(route));
        }
        Ok(node)
    }
}

impl Node {
    /// Opens the node and its listeners. The metrics port answers from before the recovery:
    /// `/live` that the node is alive, everything else that it is not serving yet, both with
    /// how far the recovery is (docs/ARCHITECTURE.md, "Recovery").
    pub async fn start(cfg: NodeConfig) -> Result<Arc<Node>> {
        let rec = Arc::<Recovery>::default();
        let early = match cfg.listen_metrics {
            Some(addr) => Some(Recovering::listen(addr, rec.clone())?),
            None => None,
        };
        let opened = Node::open_with(cfg, rec).await;
        // the same listener: a probe that connects meanwhile waits for the node's answer
        let metrics = early.map(Recovering::stop);
        let node = opened?;
        node.listen(metrics).await?;
        Ok(node)
    }
}

impl Node {
    /// Opens the node and serves until its storage faults (`Ok(false)`: the process exits 70,
    /// so that it restarts and recovers) or `stop` completes, polled first once the node
    /// serves (SIGTERM: it drains, `Ok(true)`, or false if the drain's sync failed). An error:
    /// the node did not open.
    pub async fn run<F: std::future::Future<Output = ()>>(
        cfg: NodeConfig,
        stop: impl FnOnce(Arc<std::sync::atomic::AtomicBool>) -> F,
    ) -> Result<bool> {
        let node = Node::start(cfg).await?;
        // (given the WAL's fault flag: a drain cut at its deadline says whether it faulted)
        let stop = stop(node.local.wal.fatal.clone());
        let n = node.clone();
        tokio::spawn(async move {
            let every = Duration::from_millis(n.local.cfg.repair_interval_ms.max(50));
            loop {
                tokio::time::sleep(every).await;
                n.repair_step().await;
            }
        });
        node.spawn_controller();
        tokio::select! {
            _ = node.local.until_fault() => Ok(false),
            _ = stop => {
                let drained = node.drain().await;
                let fault = |e: &anyhow::Error| tracing::error!("the drain's sync failed: {e:#}");
                Ok(drained.inspect_err(fault).is_ok())
            }
        }
    }

    /// A step of `run`'s repair loop: a repair pass, then the hand-off of what the node holds
    /// of streams no longer its own. How many batches the pass pulled.
    pub async fn repair_step(self: &Arc<Self>) -> u64 {
        // (a fenced node changes nothing on disk until it restarts, a hand-off neither:
        // `LocalNode::is_fatal`)
        if self.local.is_fatal() {
            return 0;
        }
        let (fetched, _) = self.repair_pass().await;
        if fetched > 0 {
            tracing::info!(fetched, "repair pulled missing batches");
        }
        self.hand_off().await;
        fetched
    }
}

impl Node {
    /// The nodes that take a copy of a record of the node's own: itself and its targets.
    fn copies(&self) -> u8 {
        (1 + self.targets(POSITIONS).len()) as u8
    }

    /// The copies the node's own records (reader positions, deletes) are acknowledged at.
    fn majority(&self) -> u8 {
        self.copies().min(2)
    }
}

impl Node {
    /// `LocalNode::streams` of every node: `here` is this node's page.
    async fn streams_of_all(
        self: &Arc<Self>,
        (prefix, after, limit): (String, String, u32),
        here: (Vec<String>, bool),
    ) -> Result<(Vec<String>, bool)> {
        let mut pages = vec![here];
        let q = Control::Streams {
            prefix: prefix.clone(),
            after: after.clone(),
            limit,
            local: true,
        };
        let m = self.members();
        let mut silent = 0;
        for p in &m.peers {
            let f = self.peer_control(p, &q).await;
            match f.and_then(|f| Ok(serde_json::from_slice::<ControlResp>(&f.body)?)) {
                Ok(ControlResp::Streams { names, more }) => pages.push((names, more)),
                _ => silent += 1,
            }
        }
        // a stream is placed on one node of as many failure domains as it has copies, and a
        // batch is acknowledged on two of them (`delete_stream` counts the same): a stream a
        // client was told is stored is on that many nodes, and no more are sure to hold it
        let domains: std::collections::BTreeSet<&str> =
            m.nodes.iter().map(|n| n.domain.as_str()).collect();
        let copies = (m.rules.copies.values().copied())
            .chain([m.rules.target_copies])
            .min()
            .expect("target_copies") as usize;
        let on = copies.min(domains.len()).clamp(1, 2);
        anyhow::ensure!(
            silent < on,
            "a list asks every node, and a stream is sure to be on {on}: {silent} did not answer"
        );
        Ok(merge_pages(pages, limit as usize))
    }
}


impl Node {
    /// `LocalNode::delete_stream` on the cluster: every node is asked for the stream's
    /// writers, and the delete is durable on a majority of its nodes and on every node this
    /// one reaches before this returns.
    pub async fn delete_stream(self: &Arc<Self>, stream: &str) -> Result<u64> {
        Node::delete_as(self, stream, None).await
    }

    /// `delete_stream`, fenced at the owner epoch `owner` if one is named
    /// (`Control::DeleteOwned`): refused, deleting nothing, if this node or a peer that
    /// answers promised a newer owner. A takeover that finishes before the delete asks the
    /// peers was promised by a majority, of which one answers; one that promises after is
    /// read with the writers and deleted with the stream (owned::Copy, `delete_refuses`).
    pub async fn delete_as(self: &Arc<Self>, stream: &str, owner: Option<u64>) -> Result<u64> {
        let mut fences = vec![self.local.owned_fence(stream)?];
        icecore_node::node::fenced(owner, &fences)?;
        let mut epochs = self.local.delete_writers(stream).await?;
        let end = |stream: &str| Control::CursorAt {
            stream: stream.into(),
            time_ms: u64::MAX,
        };
        // (a client's delete is served by one of the stream's nodes: `serve`)
        let peers = self.holders(stream);
        let n = peers.len() + 1;
        let need = n - n.min(2) + 1;
        let mut answered = 1;
        // every peer is asked, and the stream's nodes are counted: while the stream moves
        // (`hand_off`), a node that is leaving it may hold writers its new nodes do not yet
        for p in &self.members().peers {
            let f = self.peer_control(p, &end(stream)).await;
            let cursor = f.and_then(|f| Ok(serde_json::from_slice::<ControlResp>(&f.body)?));
            if let Some(c) = cursor.ok().and_then(ControlResp::cursor) {
                epochs.extend(c.iter().map(|x| x.1));
                answered += peers.iter().any(|h| h.cfg.id == p.cfg.id) as usize;
            }
            // and the owner epochs it promised: an owner taking over is deleted too, with no
            // batch written yet (owned::Copy, rule delete_refuses). A node of a version
            // before owned streams refuses the question, and has promised nothing
            let owned = Control::Owned {
                stream: stream.into(),
            };
            let f = self.peer_control(p, &owned).await;
            // (0: no owner was promised, and the copy names no epoch: a stream that holds
            // nothing is not deleted)
            if let Ok(ControlResp::Copy { fence, .. }) =
                f.and_then(|f| Ok(serde_json::from_slice::<ControlResp>(&f.body)?))
                && fence > 0
            {
                epochs.push(fence);
                fences.push(fence);
            }
        }
        icecore_node::node::fenced(owner, &fences)?;
        anyhow::ensure!(
            answered >= need,
            "a delete of {stream:?} asks {need} nodes for its writers: {answered} answered"
        );
        let Some((epoch, at, b)) = self.local.delete_record(stream, &epochs)? else {
            return Ok(0);
        };
        // each of the stream's nodes has applied the delete when this returns (a reader is
        // served by any of them, and one a moment behind would still serve the stream); with
        // one of them down a majority holds it, and repair brings along that node and every
        // other (the record is the nodes' own: on every node)
        let ack = self.append_to(n as u8, b, peers).await;
        anyhow::ensure!(
            ack.copies as usize >= n.min(2),
            "delete not acknowledged: {ack:?}"
        );
        self.local.deleted(stream, epoch, at);
        Ok(epoch)
    }
}

impl Node {
    /// One pass of the off-site archive (`Archive::pass`): this node's log, and the control
    /// plane's state if this node's copy is confirmed within the lease. Nothing waits for it.
    pub async fn archive_pass(&self) -> Result<()> {
        // (a fenced node archives nothing: its puts and deletes wait for its restart)
        let Some(archive) = self.archive.as_ref().filter(|_| !self.local.is_fatal()) else {
            return Ok(());
        };
        archive.pass(self).await
    }

    /// Where this node exports `stream` to (`icecore_node::export::Route`): its tenant's scope
    /// (`_`: none), while this node is its archiver by the last look of its destination
    /// (`Dest::first`); None otherwise, and for a stream that goes to no destination (a node's
    /// own). A deleted tenant's streams go to its table, by the default destination's archiver,
    /// as deleted (true): the table is emptied, as the archive's packs of it are.
    #[cfg(feature = "export")]
    pub(crate) fn export_route(&self, stream: &str) -> Option<(String, bool)> {
        let tenant = crate::archive::scope(stream);
        let deleted = tenant != "_" && self.plane.state().is_deleted(tenant);
        let dest = match deleted {
            true => crate::archive::DEFAULT.to_string(),
            false => self.archive_dest(stream).filter(|d| !d.is_empty())?,
        };
        let d = self.archive.as_ref()?.dests.get(&dest)?;
        let first = d.first(self.local.cfg.id, &self.archive_list(stream));
        first.then(|| (tenant.to_string(), deleted))
    }

    /// The nodes of a stream in the order of its list: the first of them whose heartbeat
    /// in the archive is fresh archives it (`Dest::pass`).
    pub(crate) fn archive_list(&self, stream: &str) -> Vec<u32> {
        self.nodes_of(stream)
    }

    /// The archive's destination for a stream, by name: its tenant's (`Command::SetArchive`),
    /// or the default. None: this node cannot say yet (it has confirmed no copy of the
    /// tenants since it started), and the stream waits: a tenant's batches never go to
    /// another destination than its own. A node's own streams, and a deleted tenant's, go
    /// to none (`""`).
    pub(crate) fn archive_dest(&self, stream: &str) -> Option<String> {
        if stream.starts_with("__") {
            return Some(String::new());
        }
        let default = || Some(crate::archive::DEFAULT.to_string());
        match crate::archive::scope(stream) {
            "_" => default(),
            _ if !self.local.cfg.control => default(),
            _ if self.plane.asked().is_none() => None,
            tenant if self.plane.state().is_deleted(tenant) => Some(String::new()),
            tenant => (self.plane.state().archive_of(tenant))
                .map(String::from)
                .or_else(default),
        }
    }
}

impl Node {
    /// Whether what the stream is kept by is not known yet: the node keeps the control plane,
    /// the stream may be a tenant's (`<id>/...`, and the config has no class for it), and the
    /// node has confirmed no copy of the tenants since it started. Until it has, it answers
    /// nothing about the stream that a client asks (`allow`, `serve_write`) and trims nothing
    /// of it (`class` is None): taken for a stream with no class, it would store what an
    /// extents class refuses and serve what an age limit has ended.
    ///
    /// Once the node has a copy, it goes by it however old (`class`): a class is not
    /// lease-gated as a key is. A node cut off from the leader keeps the last class it
    /// learnt, as a node keeps a class of its config file until it is restarted. The
    /// dangerous direction is trimming by an age limit an operator has since raised, on a
    /// node that cannot learn of it; refusing a tenant's every append on every node that
    /// lost the leader for a lease would be the outage instead, and the limit raised takes
    /// effect there when the node is back, as it does everywhere a quarter of a lease late.
    fn class_unknown(&self, stream: &str) -> bool {
        // (a tenant's streams are `<its id>/...`: no other name can have a tenant's class)
        let tenants = |s: &str| {
            s.split_once('/')
                .is_some_and(|(id, _)| crate::control::is_id(id))
        };
        self.local.cfg.control
            && tenants(stream)
            && self.plane.asked().is_none()
            && self.local.cfg.stream(stream).is_none()
    }
}

impl Node {
    /// Opens the control plane's log and keeps this node's copy of its state confirmed
    /// (the KeyLease model in crates/models/src/control.rs: a question to the leader every quarter of a lease).
    async fn open_control(self: &Arc<Self>) -> Result<()> {
        let voters = self.local.cfg.peers.iter().map(|p| p.id as u64);
        let cfg = crate::consensus::Config {
            id: self.local.cfg.id as u64,
            dir: self.local.cfg.data_dir.join("control"),
            voters: voters.chain([self.local.cfg.id as u64]).collect(),
            heartbeat_ms: self.local.cfg.control_heartbeat_ms,
            election_ms: self.local.cfg.control_election_ms,
            hold_commit: self.local.cfg.hold_control_commit.clone(),
        };
        let wire = Arc::new(PeerWire(Arc::downgrade(self)));
        self.plane.fence_with(self.local.fence());
        let c = Consensus::open(cfg, wire, self.plane.clone()).await?;
        let _ = self.consensus.set(c.clone());
        // (on every node, audit or not: a leader drains what any node recorded)
        let (node, leader) = (Arc::downgrade(self), c.clone());
        tokio::spawn(async move {
            // (said when it changes, not every pass)
            let (mut waits, mut counted) = (false, None);
            // the drains of what a pass stored, proposed beside the passes: each waits for
            // the control plane's commit (up to `consensus::PATIENCE` on a slow disk), and a
            // record pending meanwhile is appended by the next pass, not after them
            let mut drains: Option<tokio::task::JoinHandle<Result<()>>> = None;
            while let Some(node) = node.upgrade() {
                // (a term counted before the first append in it: a node whose
                // `icecore_control_terms_led_total` is 0 appended no audit record)
                let term = leader.led_term();
                if term.is_some_and(|t| counted != Some(t)) {
                    node.terms_led.fetch_add(1, Ordering::Relaxed);
                    counted = term;
                }
                let pending = !leader.state().pending().is_empty();
                if pending && term.is_some() {
                    let (stored, mut drained) = node.drain_audit(&leader).await;
                    if drains.as_ref().is_none_or(|d| d.is_finished()) {
                        // (the drains before, done: said with this pass)
                        if let Some(d) = drains.take()
                            && let Ok(Err(e)) = d.await
                        {
                            drained = drained.and(Err(e));
                        }
                        let leader = leader.clone();
                        drains = Some(tokio::spawn(async move {
                            propose_drains(&leader, stored).await
                        }));
                    }
                    match (&drained, waits) {
                        (Err(e), false) => tracing::warn!("the audit log waits: {e:#}"),
                        (Ok(()), true) => tracing::info!("the audit log is stored again"),
                        _ => {}
                    }
                    waits = drained.is_err();
                }
                drop(node);
                tokio::time::sleep(Duration::from_millis(AUDIT_MS)).await;
            }
        });
        let node = Arc::downgrade(self);
        tokio::spawn(async move {
            // (said when it changes, not every quarter of a lease: `/metrics` has how long)
            let mut answered = true;
            while node.strong_count() > 0 {
                let confirmed = c.confirm().await;
                match (&confirmed, answered) {
                    (Err(e), true) => tracing::warn!(
                        "the control plane does not answer (no leader in reach, or this \
                         node's log has failed): it takes no tenant's key a lease after its \
                         last confirmation, until it is answered again: {e:#}"
                    ),
                    (Ok(()), false) => tracing::info!("the control plane answers again"),
                    _ => {}
                }
                answered = confirmed.is_ok();
                tokio::time::sleep(Duration::from_millis(crate::control::CONFIRM_MS)).await;
            }
            c.shutdown().await;
        });
        Ok(())
    }

    /// `c` as the control plane is sent it: recorded in its tenant's audit stream with the
    /// time it was asked, on a node that keeps the audit log.
    fn logged(&self, c: crate::control::Command) -> crate::control::Command {
        // (a command about no tenant, a list of nodes, is in no tenant's audit log)
        match self.local.cfg.audit && c.tenant().is_some() {
            true => crate::control::Command::Logged {
                at_ms: crate::store::now_ms(),
                command: Box::new(c),
            },
            false => c,
        }
    }

    /// the Audit model's Record, on the leader: each pending audit record appended to its tenant's
    /// stream; what it returns is stored, and its drain is proposed beside the passes
    /// (`propose_drains`). A record sent again (this node, or the next leader, did not see its
    /// drain committed) is the same batch, and stored once. A tenant's records go in order;
    /// one that cannot be stored now (its stream's nodes are down) holds up that tenant's alone
    /// until the next pass (Skip). One stored whose drain does not commit holds up none
    /// (the Audit model, `NoWaitOnStored`): no drain is waited for here. Err: the first that waits,
    /// and why.
    async fn drain_audit(self: &Arc<Self>, c: &Consensus) -> (Vec<(String, u64)>, Result<()>) {
        let state = c.state();
        let (mut waits, mut first, mut stored) = (HashSet::new(), None, vec![]);
        for p in state.pending() {
            if waits.contains(&p.tenant) {
                continue;
            }
            match self.audit_one(p).await {
                Ok(()) => stored.push((p.tenant.clone(), p.seq)),
                Err(e) => {
                    waits.insert(p.tenant.clone());
                    first.get_or_insert(e);
                }
            }
        }
        (stored, first.map_or(Ok(()), Err))
    }

    /// One pending audit record: stored, or refused by the store for good (other bytes under
    /// its identity, a floor above its epoch), which is dropped, counted and logged rather
    /// than retried in front of the others. Its drain is the caller's.
    async fn audit_one(self: &Arc<Self>, p: &crate::control::Pending) -> Result<()> {
        {
            let (b, stream) = (
                crate::control::audit_batch(p)?,
                crate::control::audit_stream(&p.tenant),
            );
            // (as many as the stream's placement holds: a tenant kept on one copy, one)
            let copies = self
                .majority()
                .min(self.nodes_of(&stream).len().max(1) as u8);
            let ack = if self.holds(&stream) {
                self.append(copies, b).await
            } else {
                let body = encode_append(copies, &b);
                let f = self
                    .forward(&stream, Kind::Append, body, ack_unknown, false)
                    .await?;
                parse_frame_ack(&f)?
            };
            match ack.status {
                AckStatus::Ok | AckStatus::Duplicate => {
                    self.audited.fetch_add(1, Ordering::Relaxed);
                }
                // (a floor above it, or retention past it, is a conflict too: `Reserve::Expired`)
                AckStatus::Conflict => {
                    self.audit_dropped.fetch_add(1, Ordering::Relaxed);
                    tracing::error!(
                        "audit record {} of {stream:?} dropped: the stream refuses it for good \
                         (another batch under its identity, or a floor above it)",
                        p.seq
                    );
                }
                // (a rejection is of the request, not the record: more copies than the stream
                // has, or a node that cannot take it now. It waits, and holds up its tenant)
                AckStatus::Unknown | AckStatus::Rejected => {
                    bail!("audit record {} of {stream:?}: {ack:?}", p.seq)
                }
            }
            Ok(())
        }
    }
}

/// A client connection's link to a node (`Node::relay_link`), dialed under its lock.
type RelaySlot = Arc<tokio::sync::Mutex<Weak<RpcClient>>>;

impl Node {
    /// The link to `p` that carries the relayed feeds of the client connection `tx` is
    /// (`relay_feed`): one a client connection and node, dialed by its first feed and closed
    /// with its last. With a link a feed, each feed had a connection's `CONN_OUT_BYTES` at the
    /// stream's node: 256 feeds of one client connection that read nothing took that node past
    /// 384 MiB (features/memory.feature). A client's feed ends only with its connection or an
    /// error (which ends it at its node too), so sharing a link ends no feed early.
    /// Limitation: a feed this node ends (its key refused) goes on at its node, its frames
    /// dropped here, until the client's connection closes; a frame that ends one feed if keys
    /// are refused often on connections that stay
    async fn relay_link(&self, p: &Peer, tx: &Out) -> Result<Arc<RpcClient>> {
        // (a connection's meter is its own: `Out::meter`. One held by the link it keys is not
        // freed, so its address is not another connection's while the link lives. An `Out`
        // with none is a test's: they share one)
        let key = (tx.meter().map_or(0, |m| m.id()), p.cfg.id);
        // (the first feeds come at once: they wait for one dial, not each dial one)
        let slot = self.relays.lock().entry(key).or_default().clone();
        let mut link = slot.lock().await;
        if let Some(c) = link.upgrade().filter(|c| !c.is_closed()) {
            return Ok(c);
        }
        let c = Arc::new(self.dial(p).await?);
        *link = Arc::downgrade(&c);
        drop(link);
        // (the links no feed holds, and no feed is dialing, go)
        let gone = |s: &RelaySlot| {
            Arc::strong_count(s) == 1 && s.try_lock().is_ok_and(|l| l.strong_count() == 0)
        };
        self.relays.lock().retain(|_, s| !gone(s));
        Ok(c)
    }

    /// A live feed of a stream this node does not hold: the feed of one of the stream's nodes,
    /// the first that takes it, frame for frame, over the link that carries the client
    /// connection's feeds to that node (`relay_link`: a feed ends with its connection, and
    /// the link with the last). When that node ends it the client is told, and asks again: it
    /// knows what it has, which this node does not. The stream's node sees a peer: a key's
    /// feed is asked for again here (`feed_goes_on`), before each frame is passed on.
    async fn relay_feed(
        &self,
        stream: &str,
        req: Frame,
        ident: Ident,
        traffic: Option<&Traffic>,
        tx: Out,
    ) {
        self.forwarded.fetch_add(1, Ordering::Relaxed);
        let mut end = format!("none of stream {stream:?}'s nodes took the feed");
        for p in self.holders(stream) {
            let Ok(c) = self.relay_link(&p, &tx).await else {
                continue;
            };
            // (a few frames ahead of the client, each within the room it holds on the client's
            // connection (`feed_admitted`): what it does not read waits on the stream's node)
            let sub = c.feed_admitted(Kind::Subscribe, req.body.clone(), 4, tx.meter().cloned());
            let Ok((_, mut rx)) = sub.await else { continue };
            loop {
                // (the client gone: this returns, and the link's last feed dropping `c` ends
                // the feeds on its node)
                let f = tokio::select! {
                    f = rx.recv() => Some(f),
                    _ = tx.closed() => return,
                    () = key_asked_again(ident) => None,
                };
                // (refused: this returns; the feed goes on at its node until the link ends)
                if !self
                    .local
                    .feed_goes_on(ident, stream, req.req_id, &tx, &mut None)
                    .await
                {
                    return;
                }
                let Some(f) = f else { continue };
                let Some((f, mut room)) = f else { break };
                if let Some(t) = traffic {
                    t.sent_bytes
                        .fetch_add(f.body.len() as u64, Ordering::Relaxed);
                }
                // (the client gone: `closed` above ends this at the next turn)
                let f = Frame::new(f.kind, req.req_id, f.body);
                let _ = tx.send(f, &mut room).await;
            }
            end = format!("node {} ended the feed of stream {stream:?}", p.cfg.id);
            break;
        }
        let end = Frame::new(Kind::Error, req.req_id, Bytes::from(end));
        let _ = tx.send(end, &mut None).await;
    }
}

impl Node {
    /// The members of a feed of several streams this node does not hold (MultiRelay:
    /// crates/models/src/multirelay.rs). Each member's changes go to one of its nodes, the
    /// first that takes them, over a feed of several streams this node opens there (a pipe:
    /// one per node, on a connection of its own), and what each pipe sends back, its answers
    /// and its pushes, is passed on as it is: each pipe is that node's `many_feed`.
    /// - `route_kept`: a member's changes go to the pipe its first add went to, while that
    ///   pipe lives: an add after a remove sent elsewhere would race what the pipe still sends.
    /// - `removed_from_peer`: a remove is answered by the pipe's answer, passed on, after what
    ///   it sent of the member before it.
    /// - `end_on_peer_end`: a pipe that ends ends the feed, and its reader asks again, as for
    ///   one stream (`relay_feed`): it knows what it has, which this node does not.
    ///
    /// The member's node sees a peer: a key's feed is asked for again here (`feed_goes_on`),
    /// before each push is passed on.
    async fn relay_many(
        &self,
        req_id: u64,
        ident: Ident,
        traffic: Option<&Traffic>,
        tx: Out,
        mut changes: tokio::sync::mpsc::Receiver<SubscribeMany>,
    ) -> Option<String> {
        self.forwarded.fetch_add(1, Ordering::Relaxed);
        // each node's pipe: its connection, and the feed's req_id on it
        let mut pipes: HashMap<u32, (RpcClient, u64)> = HashMap::new();
        // Limitation: a route per stream added while its pipe lives (`route_kept`), so a feed that
        // turns over many streams keeps one per stream it saw; drop one on its pipe's answer
        // to a remove if that grows
        let mut routes: HashMap<String, u32> = HashMap::new();
        let (from_tx, mut from) =
            tokio::sync::mpsc::channel::<(u32, Option<icecore_wire::rpc::Admitted>)>(16);
        loop {
            let got = tokio::select! {
                c = changes.recv() => {
                    let c = c?;
                    let mut by: BTreeMap<u32, SubscribeMany> = BTreeMap::new();
                    let mut done = FeedChanged::default();
                    for stream in c.remove {
                        match routes.get(&stream) {
                            Some(&p) => by.entry(p).or_default().remove.push(stream),
                            None => done.removed.push(stream),
                        }
                    }
                    for stream in c.add {
                        let mut route = routes.get(&stream).copied();
                        for p in self.holders(&stream) {
                            if route.is_some() {
                                break;
                            }
                            if let std::collections::hash_map::Entry::Vacant(e) = pipes.entry(p.cfg.id) {
                                let Ok(c) = self.dial(&p).await else { continue };
                                e.insert((c, 0));
                            }
                            route = Some(p.cfg.id);
                        }
                        match route {
                            Some(p) => {
                                routes.insert(stream.clone(), p);
                                by.entry(p).or_default().add.push(stream);
                            }
                            None => {
                                let why = format!("none of stream {stream:?}'s nodes took it");
                                done.refused.push((stream, why));
                            }
                        }
                    }
                    for (p, c) in by {
                        let body = Bytes::from(serde_json::to_vec(&c).expect("json"));
                        let (pipe, id) = pipes.get_mut(&p).expect("a route's pipe");
                        if *id != 0 {
                            // (a pipe that fails here ends: its forwarder says so)
                            let _ = pipe.again(Frame::new(Kind::SubscribeMany, *id, body)).await;
                            continue;
                        }
                        // (a few frames ahead of the reader, each within the room it holds on
                        // the reader's connection: what it does not read waits on the member's
                        // node)
                        let rx = pipe.feed_admitted(Kind::SubscribeMany, body, 4, tx.meter().cloned());
                        let rx = rx.await;
                        let rx = rx.map(|(at, rx)| (*id = at, rx).1);
                        let from_tx = from_tx.clone();
                        tokio::spawn(async move {
                            if let Ok(mut rx) = rx {
                                while let Some(f) = rx.recv().await
                                    && from_tx.send((p, Some(f))).await.is_ok()
                                {}
                            }
                            // (ended, or none opened: the relay ends the feed)
                            let _ = from_tx.send((p, None)).await;
                        });
                    }
                    // (the reader gone: `closed` below ends this at the next turn)
                    if done != FeedChanged::default() {
                        let body = serde_json::to_vec(&done).expect("json");
                        tx.send(Frame::new(Kind::ControlResp, req_id, body.into()), &mut None)
                            .await;
                    }
                    continue;
                }
                f = from.recv() => Some(f.expect("a sender: `from_tx`")),
                _ = tx.closed() => return None,
                () = key_asked_again(ident) => None,
            };
            // a key's feed asked for again: as it waits, and before each push is passed on
            let ask = match &got {
                None => routes.keys().next().cloned(),
                Some((_, Some((f, _)))) if f.kind == Kind::Push => {
                    let stream = Batch::stream_of(&f.body).unwrap_or_default();
                    Some(String::from_utf8_lossy(stream).into_owned())
                }
                Some(_) => None,
            };
            if let Some(s) = ask
                && !self
                    .local
                    .feed_goes_on(ident, &s, req_id, &tx, &mut None)
                    .await
            {
                return None;
            }
            let Some((p, f)) = got else { continue };
            // (the client is told, and asks again; dropping the pipes ends the rest. A node's
            // `Error` is passed on, and its pipe ends after it)
            let Some((f, mut room)) = f else {
                return Some(format!("node {p} ended the feed of its streams"));
            };
            if let Some(t) = traffic {
                t.sent_bytes
                    .fetch_add(f.body.len() as u64, Ordering::Relaxed);
            }
            if !tx.send(Frame::new(f.kind, req_id, f.body), &mut room).await {
                return None;
            }
        }
    }


    /// The requests `LocalNode::control` passes to the cluster.
    async fn control_cluster(self: &Arc<Self>, c: Control, ident: Ident) -> Result<ControlResp> {
        let _ = ident;
        Ok(match c {
            Control::Repair => {
                let (fetched, mut errors) = self.repair_pass().await;
                // then what the node holds of streams that are no longer its own goes to
                // their nodes
                errors.extend(self.hand_off().await.1);
                ControlResp::Repair { fetched, errors }
            }
            // (a key by its token, or by its tenant, id and digest: a share link's, which holds
            // no secret; one rule for both)
            Control::Admit {
                key,
                rate,
                bytes,
                local,
            } => {
                let wait_ns = self.admit_rate(&key, rate, bytes, local).await;
                ControlResp::Admit { wait_ns }
            }
            // (a cluster without tenants takes none of their requests: `edition_serves` says so first)
            Control::Tenant { .. }
            | Control::Tenants
            | Control::Scope { .. }
            | Control::ScopeOf { .. } => bail!("a tenant's request needs the Enterprise edition"),
            Control::Nodes { stream } => {
                let m = self.members();
                let member = |id| m.nodes.iter().find(|n| n.id == id).cloned();
                ControlResp::Nodes {
                    nodes: self
                        .nodes_of(&stream)
                        .into_iter()
                        .filter_map(member)
                        .collect(),
                    dedup: self.local.dedup_window(),
                }
            }
            Control::Placement => {
                let m = self.members();
                ControlResp::Placement {
                    version: m.version,
                    nodes: m.nodes.clone(),
                    rules: m.rules.clone(),
                    settled: self.handed_off.load(Ordering::Acquire),
                    waits: ids(self.waits()),
                }
            }
            Control::Place {
                version,
                nodes,
                rules,
            } => ControlResp::Placed {
                adopted: self.adopt_list(version, nodes, rules).await?,
            },
            Control::Lacks { log, batches } => {
                // (the Placement model in crates/models/src/mesh_b.rs, VouchFor: only a node that holds the stream by
                // its own list vouches. One that is ahead may be leaving the stream itself.)
                anyhow::ensure!(
                    self.holds(&log.stream),
                    "stream {:?} is not this node's by its list (version {})",
                    log.stream,
                    self.members().version
                );
                let lacks = |&(first_seq, ident): &(u64, u64)| {
                    let id = BatchId {
                        log: log.clone(),
                        first_seq,
                    };
                    !self.local.store.has(&id, ident)
                };
                ControlResp::Lacks {
                    seqs: batches.iter().filter(|b| lacks(b)).map(|b| b.0).collect(),
                }
            }
            Control::Inventory {
                from,
                max,
                incarnation,
                asker,
                ..
            } => {
                let from = self.local.store.rejoin(from, incarnation);
                let max = max.min(INVENTORY_RECORDS) as usize;
                // (one whose index does not read: an error, and the peer's pass ends till the next)
                let h = self.local.store.hot_stats();
                let few = h.hot + h.dormant <= INVENTORY_FEW as u64;
                let page = if few { INVENTORY_FEW } else { INVENTORY_PAGE };
                let peer = match ident {
                    Ident::Peer(p, _) => Some(p),
                    _ => None,
                };
                if let Some(p) = peer {
                    self.askers.lock().insert(p, asker);
                }
                let skip =
                    |log: &LogId, end| peer.is_some_and(|p| self.acked_whole(p, asker, log, end));
                let (next, end, logs) = self
                    .local
                    .store
                    .inventory(from, max, page, skip)
                    .map_err(anyhow::Error::msg)?;
                ControlResp::Inventory(Inventory {
                    incarnation: self.local.incarnation,
                    next,
                    end,
                    logs,
                })
            }
            c @ (Control::Delete { .. } | Control::DeleteOwned { .. }) => {
                let (stream, owner) = c.delete_of().context("a delete")?;
                // a tenant's stream: the delete is recorded before it is done (the Audit model,
                // Propose). One that fails then is recorded as asked, and its retry again
                // Whether it is a tenant's is the log's to say: this node's copy may not hold
                // a tenant just created (it is confirmed every few seconds), and a delete sent
                // then went unrecorded. Every name shaped as a tenant's is asked
                let shaped = stream
                    .split_once('/')
                    .is_some_and(|(t, _)| crate::control::is_id(t));
                if self.local.cfg.audit && shaped {
                    let c = (self.consensus.get()).context("this node keeps no control plane")?;
                    let asked = crate::control::Command::StreamDeleted {
                        stream: stream.clone(),
                    };
                    let recorded = c.propose(self.logged(asked)).await?;
                    recorded.map_err(|why| anyhow!("the delete is not recorded: {why}"))?;
                }
                ControlResp::Deleted {
                    epoch: Node::delete_as(self, &stream, owner).await?,
                }
            }
            c @ (Control::Promise { .. } | Control::Own { .. } | Control::Owned { .. }) => {
                self.owned_control(c, ident).await?
            }
            c => return self.local.control(c, ident).await,
        })
    }

    /// An owner's requests (`Control::Promise`, `Own`, `Owned`), on this node's copy of the
    /// stream (`LocalNode::owned_control`), if it is one of the stream's nodes: an owner asks
    /// each of them itself. A peer's look (`Owned`, `pull_copies`) is answered by a node the
    /// list left out too, which may still hold the stream. A node new to the stream since it
    /// last settled promises nothing (OwnedLists rule `gained_refuses`): its copy may be short
    /// of what the stream's earlier nodes acknowledged, and a takeover from it would number over
    /// them.
    async fn owned_control(&self, c: Control, ident: Ident) -> Result<ControlResp> {
        let (Control::Promise { stream, .. }
        | Control::Own { stream, .. }
        | Control::Owned { stream }) = &c
        else {
            unreachable!("an owner's request")
        };
        let look = matches!((&c, ident), (Control::Owned { .. }, Ident::Peer(..)));
        anyhow::ensure!(
            look || self.holds(stream),
            "this node is not one of {stream:?}'s"
        );
        let new = matches!(c, Control::Promise { .. }) && self.gained(stream);
        anyhow::ensure!(
            !new,
            "this node is new to {stream:?} and has not settled under the list"
        );
        self.local.owned_control(c).await
    }

    /// The stream's nodes by each list since the node last settled, as a mask, and how many of
    /// them an append it accepts must be confirmed by too: `copies`, or as many as the list
    /// places it on (Placement rule `joint_ack`, `MC_move_end_single_ack`: a reader that goes by
    /// a list before finds every acknowledged batch on its nodes). None once it settled.
    pub(crate) fn joint(&self, stream: &str, copies: u8) -> Vec<(u32, u32)> {
        let since = self.since.lock();
        (since.iter())
            .map(|l| placed_by(stream, &l.nodes, &l.rules))
            .map(|on| {
                let of = on.iter().fold(0u32, |m, &id| m | 1 << id);
                (of, (copies as u32).min(on.len() as u32))
            })
            .collect()
    }

    /// The node holds `stream` and is new to it since it last settled: not one of its nodes by
    /// one of the lists it went by since (OwnedLists `gained_refuses`). One it does not hold it
    /// neither promises nor takes copies of.
    fn gained(&self, stream: &str) -> bool {
        // (its config's list places nothing: a node added with a config naming it was on no
        // list of the cluster's, Placement rule `config_unsettled`)
        let new = |l: &Listed| {
            l.version == 0 || !placed_by(stream, &l.nodes, &l.rules).contains(&self.local.cfg.id)
        };
        self.holds(stream) && self.since.lock().iter().any(new)
    }

    /// Before the node settles under its list (`repair_pass`, every peer followed): of each
    /// owned stream it holds some of and is new to, the copies of a majority of the stream's
    /// nodes by each list it went by since it last settled, the best taken as a hand-off's
    /// (`LocalNode::handed_copy`'s word: the log, how far it is held as gone, the mark). Else
    /// it says 0 of the batches repair brought it, and a takeover from it numbers over what
    /// they acknowledged (crates/models/src/owned.rs, OwnedLists `Settle`, rule
    /// `settle_pulls`). An error: a list of which fewer than a majority answered.
    async fn pull_copies(&self) -> Result<()> {
        let since = self.since.lock().clone();
        let mut streams: Vec<String> = (self.local.store.frontiers(None).into_iter())
            .filter(|f| f.log.writer == OWNER)
            .map(|f| f.log.stream)
            .collect();
        streams.sort();
        streams.dedup();
        for stream in streams.iter().filter(|s| self.gained(s)) {
            let look = Control::Owned {
                stream: stream.clone(),
            };
            let mut copies = vec![];
            for l in &since {
                let of = placed_by(stream, &l.nodes, &l.rules);
                // (that list's nodes, those the list now leaves out included)
                let peers = peers_of(&self.local.cfg, &l.nodes, &self.members().peers)?;
                // (this node, if one of them: its copy is its own, and one better than the
                // copy it takes refuses that as fenced; counted, not asked)
                let mut answered = usize::from(of.contains(&self.local.cfg.id));
                for p in peers.iter().filter(|p| of.contains(&p.cfg.id)) {
                    let answer = self.peer_control(p, &look).await;
                    let answer = answer.and_then(|f| Ok(serde_json::from_slice(&f.body)?));
                    if let Ok(ControlResp::Copy {
                        log, held, acked, ..
                    }) = answer
                    {
                        answered += 1;
                        copies.push((log, held, acked));
                    }
                }
                let why = format!(
                    "{answered} of {stream:?}'s {} earlier nodes answered",
                    of.len()
                );
                anyhow::ensure!(answered * 2 > of.len(), why);
            }
            // (the best as an owner ranks it, of those that took a log: by the last of its
            // runs, then by held)
            copies.retain(|c| !c.0.is_empty());
            let rank = |c: &(Vec<(u64, u64)>, u64, u64)| (c.0.last().map_or(0, |r| r.0), c.1);
            if let Some((log, held, acked)) = copies.into_iter().max_by_key(rank) {
                let (epoch, start) = *log.last().expect("a log");
                let own = Control::Own {
                    stream: stream.clone(),
                    epoch,
                    log,
                    batch: None,
                    gone: held.min(start.max(acked)),
                    acked,
                    ckpt: None,
                };
                let answer = self.local.owned_control(own).await?;
                let keeps = |r: &Refused| matches!(r, Refused::Fenced(_) | Refused::Deleted(_));
                let took = matches!(&answer, ControlResp::Copy { refused, .. } if refused.as_ref().is_none_or(keeps));
                let why = format!("{stream:?}'s copy refused: {answer:?}");
                anyhow::ensure!(took, why);
            }
        }
        Ok(())
    }
}

impl Node {
    /// The stream's nodes, in the order a request for it tries them (`placement::nodes_of`;
    /// the Placement model in crates/models/src/mesh_b.rs): as many as its config's `copies`, else `target_copies`.
    /// The nodes' own streams (`__...`: reader positions and deletes) are on every node.
    fn nodes_of(&self, stream: &str) -> Vec<u32> {
        let m = self.members();
        if stream.starts_with("__") {
            let peers = m.peers.iter().map(|p| p.cfg.id);
            return std::iter::once(self.local.cfg.id).chain(peers).collect();
        }
        // (a node the list leaves out is in none of its nodes: a node of no stream)
        placed_by(stream, &m.nodes, &m.rules)
    }

    /// This node takes a peer's batch of the stream: it is one of the stream's nodes by its
    /// list, or by a list since it last settled (Placement rule `joint_fanout`: a node the
    /// stream is leaving takes the batches of what it hands off; crates/models/src/mesh_b.rs,
    /// `accepts`, `MC_move_fanout`). What it takes after its vouches it does not give up for
    /// them (`recompare`). It sends none of them on: a replicate never fans out further.
    pub(crate) fn takes(&self, stream: &str) -> bool {
        let me = self.local.cfg.id;
        self.holds(stream)
            || (self.since.lock().iter())
                .any(|l| placed_by(stream, &l.nodes, &l.rules).contains(&me))
    }

    /// The peers an append of `stream` also goes to, past `targets` (its nodes by the list):
    /// its nodes by each list since this node settled (Placement rule `joint_fanout`), so that
    /// `joint_ack`'s count by an earlier list is met with no wait for a settle. Bounded: they
    /// are some of the cluster's nodes, and `place` gives no list while two nodes have not
    /// settled, so with a node down a stream's lists since are its last two.
    fn fan_also(&self, stream: &str, targets: &[Arc<Peer>]) -> Vec<Arc<Peer>> {
        let since = self.since.lock().clone();
        if since.is_empty() || stream.starts_with("__") {
            return vec![];
        }
        let (m, me) = (self.members(), self.local.cfg.id);
        let mut old = self.old_peers.lock();
        let mut out: Vec<Arc<Peer>> = Vec::new();
        for l in &since {
            for id in placed_by(stream, &l.nodes, &l.rules) {
                let seen = |p: &Arc<Peer>| p.cfg.id == id;
                if id == me || targets.iter().any(seen) || out.iter().any(seen) {
                    continue;
                }
                let have = m.peers.iter().chain(old.iter()).find(|p| seen(p)).cloned();
                let p = have.or_else(|| {
                    let n = l.nodes.iter().find(|n| n.id == id)?;
                    let p = peers_of(&self.local.cfg, std::slice::from_ref(n), &[]).ok()?;
                    let p = p.into_iter().next()?;
                    old.push(p.clone());
                    Some(p)
                });
                out.extend(p);
            }
        }
        out
    }

    /// This node stores the stream: it is one of the stream's nodes.
    pub(crate) fn holds(&self, stream: &str) -> bool {
        if self.members.read().all_hold {
            return true;
        }
        self.nodes_of(stream).contains(&self.local.cfg.id)
    }

    /// The peers that store the stream, in the order a request for it tries them.
    fn holders(&self, stream: &str) -> Vec<Arc<Peer>> {
        let m = self.members();
        if m.all_hold {
            return m.peers.clone();
        }
        let peer = |id| m.peers.iter().find(|p| p.cfg.id == id).cloned();
        self.nodes_of(stream).into_iter().filter_map(peer).collect()
    }

    /// Admits `bytes` of the rate `key` names at `rate`: how long the append waits, None if
    /// longer than it may (crates/models/src/rate.rs). Counted by the first node of
    /// `rate_order` that answers (`forward`), this one if it comes first or none before it
    /// answers; `local`: a node asked this one, which counts it (a request is passed on once).
    /// So the cluster has one counter for a key while its nodes go by one list and answer;
    /// a fault (that node down, or back) starts another, with one more burst.
    /// Limitation: a node before this one that does not answer costs each append its RPC
    /// timeout; mark it down for a while if that shows.
    pub async fn admit_rate(&self, key: &str, rate: u64, bytes: u64, local: bool) -> Option<u64> {
        if !local {
            let m = self.members();
            let q = Control::Admit {
                key: key.into(),
                rate,
                bytes,
                local: true,
            };
            // (every other node of the list is a peer: `peers_of`)
            let order = rate_order(&m.nodes, key);
            let before = order.iter().take_while(|&&id| id != self.local.cfg.id);
            for p in before.filter_map(|&id| m.peers.iter().find(|p| p.cfg.id == id)) {
                let f = self.peer_control(p, &q).await;
                if let Ok(ControlResp::Admit { wait_ns }) =
                    f.and_then(|f| Ok(serde_json::from_slice(&f.body)?))
                {
                    return wait_ns;
                }
            }
        }
        let new = || Arc::new(Limiter::new(rate));
        let l = self
            .rates
            .lock()
            .entry(key.into())
            .or_insert_with(new)
            .clone();
        l.admit_at(
            bytes,
            crate::clock::elapsed(self.local.started).as_nanos() as u64,
            rate,
        )
    }

    /// The list of nodes the node goes by now.
    fn members(&self) -> Arc<Members> {
        self.members.read().clone()
    }

    /// The list of nodes the node goes by, and its version (0: its config's).
    pub fn placement(&self) -> (u64, Vec<Member>) {
        let m = self.members();
        (m.version, m.nodes.clone())
    }

    /// How the node's list places streams.
    pub fn rules(&self) -> Rules {
        self.members().rules.clone()
    }

    /// Goes by a newer list of the cluster's nodes (`Control::Place`, or a peer's list seen
    /// in repair; the Placement model in crates/models/src/mesh_b.rs, Learn): true if `nodes` at `version` is newer than
    /// the node's list and now is it. The list is on disk before the node goes by it. From
    /// then on the node takes nothing of a stream that is no longer its own and hands off
    /// what it holds of it (`hand_off`); what it lacks of the streams that are now its own it
    /// takes from its peers, whose logs it follows again from their start.
    ///
    /// The list says how it places streams (`rules`): the nodes a stream is on no longer come
    /// from each node's config, which nothing checked against the others'. A list of a scheme
    /// this node does not know is refused: the node stays on its list, and takes nothing its
    /// own list does not give it (the Placement model in crates/models/src/mesh_b.rs: a node that has not learned).
    pub async fn adopt_list(&self, version: u64, nodes: Vec<Member>, rules: Rules) -> Result<bool> {
        let _g = self.adopting.lock().await;
        let old = self.members();
        // (version 0 is each node's own config: a peer's is not this node's, and it is never
        // adopted, whatever its place among lists of one version)
        let newer = rank(version, &nodes, &rules) > rank(old.version, &old.nodes, &old.rules);
        if version == 0 || !newer {
            return Ok(false);
        }
        anyhow::ensure!(!nodes.is_empty(), "a list of no nodes");
        // (a list of nodes asks nothing of the entitlement: crates/models/src/entitlement.rs,
        // NodesNeverRefused)
        // (two nodes at one address would be one node vouching twice for a stream)
        let twice = |n: &Member| nodes.iter().filter(|m| m.addr == n.addr).count() > 1;
        if let Some(n) = nodes.iter().find(|n| twice(n)) {
            bail!("address {} is given twice", n.addr);
        }
        let new = Members::new(&self.local.cfg, version, nodes, rules, &old.peers);
        let new = new.inspect_err(|e| tracing::error!("a list of nodes it cannot go by: {e:#}"))?;
        // (the list it went by, kept till it settles under this one: OwnedLists `List`)
        let mut since = self.since.lock().clone();
        since.push(Listed {
            version: old.version,
            nodes: old.nodes.clone(),
            rules: old.rules.clone(),
        });
        self.save_placement(&new, false, &since)?;
        *self.since.lock() = since;
        // what the list gave the node is in its peers' logs, from their start; a list that
        // can have given it nothing leaves it where it is in them (and as far as it had
        // followed them under the list before). Every peer's, not only this list's: one it
        // leaves out may be in the next, and where this node got to in its log was under a
        // list that may have given this node less (the Placement model in crates/models/src/mesh_b.rs, Learn)
        let none = gains_none(
            self.local.cfg.id,
            (&old.nodes, &old.rules),
            (&new.nodes, &new.rules),
        );
        if !none {
            self.local.store.forget_peers();
            self.followed.store(false, Ordering::Release);
        }
        tracing::info!(version, nodes = new.nodes.len(), "adopted a list of nodes");
        *self.members.write() = Arc::new(new);
        // a batch counted below target for a node that is no longer one of its stream's:
        // that node is sent nothing of it any more, and will not confirm it
        self.under.lock().retain(|log, m| {
            let its = self.holders(&log.stream);
            let its: u32 = its.iter().map(|p| 1 << p.cfg.id).sum();
            m.retain(|_, at| {
                at.2 &= its;
                at.2 != 0
            });
            !m.is_empty()
        });
        self.handed_off.store(false, Ordering::Release);
        *self.settle_waits.lock() = None;
        self.look.store(true, Ordering::Release);
        // a feed of a stream that is no longer this node's ends (`cursor_feed`): each looks
        self.local.store.wake_watchers();
        Ok(true)
    }

    /// Whether every peer that may serve a reader goes by the list of `version` or a newer
    /// one (Placement rule `settle_waits`): each node of its list answers so, and so does each
    /// node only a list since it last settled names, unless it does not answer at all. One the
    /// newest list drops that is down is forgotten (rule `forget_dropped`): one taken out for
    /// good holds no settle up; back, it is asked as any, and answers nothing till it looked
    /// (`restart_looks`).
    async fn peers_go_by(&self, version: u64) -> bool {
        let m = self.members();
        let goes_by = |r: Result<Frame>| {
            let r = r
                .ok()
                .and_then(|f| serde_json::from_slice::<ControlResp>(&f.body).ok());
            match r {
                Some(ControlResp::Placement { version: v, .. }) => Some(v >= version),
                _ => None,
            }
        };
        for p in m.peers.iter() {
            if goes_by(self.peer_control(p, &Control::Placement).await) != Some(true) {
                *self.settle_waits.lock() = Some(p.cfg.id);
                return false;
            }
        }
        let since = self.since.lock().clone();
        for l in &since {
            // (a list the node went by is one it could go by: its nodes are peers)
            let of = peers_of(&self.local.cfg, &l.nodes, &m.peers).unwrap_or_default();
            for p in of
                .iter()
                .filter(|p| !m.peers.iter().any(|q| q.cfg.id == p.cfg.id))
            {
                if goes_by(self.peer_control(p, &Control::Placement).await) == Some(false) {
                    *self.settle_waits.lock() = Some(p.cfg.id);
                    return false;
                }
            }
        }
        *self.settle_waits.lock() = None;
        true
    }

    /// The nodes the node's settle waits for (the Placement answer's `waits`; the Replace
    /// model's `waits_only`): none once settled; else the peers its last repair pass, hand-off
    /// and `peers_go_by` waited for, and itself for anything else (a look not done yet).
    fn waits(&self) -> u32 {
        waits_of(
            self.handed_off.load(Ordering::Acquire),
            self.looked.load(Ordering::Acquire),
            self.local.cfg.id,
            self.repair_waits.load(Ordering::Acquire),
            self.hand_off_waits.load(Ordering::Acquire),
            *self.settle_waits.lock(),
        )
    }

    /// Whether the node, on its config's list (version 0), agrees with that list's nodes it
    /// heard at its last repair pass (Placement rule `config_agree`: crates/models/src/mesh_b.rs,
    /// `MC_move_join`): none goes by another list (`config_disagree`), and a majority of them,
    /// itself among them, by the very same (`config_majority`). A joiner's config list names
    /// other nodes than the old nodes' own. On an operator's list (a version above 0), true.
    /// Once it agreed it stays agreed till it restarts (`agreed`): a joiner never hears a
    /// majority of its list go by it, and a node that did is one of the cluster's.
    fn config_agrees(&self) -> bool {
        let m = self.members();
        if m.version != 0 || self.agreed.load(Ordering::Acquire) {
            return true;
        }
        let mine = list_key(0, &m.nodes, &m.rules);
        let lists = self.peer_lists.lock();
        let heard: Vec<(u64, u64)> = m
            .peers
            .iter()
            .filter_map(|p| lists.get(&p.cfg.id).copied())
            .collect();
        let agrees = list_agrees(mine, &heard, m.nodes.len());
        if agrees {
            self.agreed.store(true, Ordering::Release);
        }
        agrees
    }

    /// Asks the peers' lists once the node started, and goes by the newest (`repair_peer`'s
    /// adopt): till a peer answered it answers no read with nothing more and
    /// acknowledges nothing (Placement rule `restart_looks`, `MC_move_end_no_look`: a node
    /// back on a list a newer one dropped it from would answer by it).
    pub(crate) async fn look(&self, read: bool) -> bool {
        // (and, for a read with nothing more, again while on its config's list it does not
        // agree with its list's nodes, as last heard: `config_agrees`, which that read waits
        // on; an append does not, `config_agree` gating no ack)
        let was = self.looked.load(Ordering::Acquire);
        if was && (!read || self.config_agrees()) {
            return true;
        }
        // (one at a time: a read that comes while another asks waits for its answer, and goes by
        // it, rather than being refused before it is in)
        let mut at = match was {
            true => Some(self.reasked.lock().await),
            false => None,
        };
        if let Some(at) = at.as_mut() {
            if self.config_agrees() {
                return true;
            }
            // (at most once a down mark's time, 250 ms: a read that comes sooner waits out the
            // rest and asks then, not refused for the wait: a peer may just have come back)
            let gap = Duration::from_millis(250);
            if let Some(t) = **at {
                let since = crate::clock::now() - t;
                if since < gap {
                    tokio::time::sleep(gap - since).await;
                }
            }
            **at = Some(crate::clock::now());
        }
        let m = self.members();
        let asks = m.peers.iter().map(|p| async move {
            // (a read's re-ask dials a peer marked down too: one back within the mark may be
            // the majority the read needs, and the read is refused without it)
            if was {
                *p.down_until.lock() = None;
            }
            let f = self.peer_control(p, &Control::Placement).await.ok();
            let r = f.and_then(|f| serde_json::from_slice::<ControlResp>(&f.body).ok());
            // (one statement: an answer that is not a list is none, as a peer that did not answer)
            #[rustfmt::skip]
            let Some(ControlResp::Placement { version, nodes, rules, .. }) = r else {
                self.peer_lists.lock().remove(&p.cfg.id);
                return None;
            };
            self.peer_lists
                .lock()
                .insert(p.cfg.id, list_key(version, &nodes, &rules));
            Some((version, nodes, rules))
        });
        // (a read's re-ask ends once the list agrees: a peer that hangs holds up no read whose
        // list a majority already goes by)
        let mut asks: FuturesUnordered<_> = asks.collect();
        let mut heard = Vec::new();
        while let Some(said) = asks.next().await {
            heard.extend(said);
            if was && self.config_agrees() {
                break;
            }
        }
        // (one peer heard, or none to hear. Limitation: one peer, not a majority of the stream's
        // nodes: the same at the model's bound, a stream's list of three; none at all fails,
        // `MC_move_end_no_look`; a majority if a bound of five shows one stale peer is short)
        let looked = was || !heard.is_empty() || m.peers.is_empty();
        for (version, nodes, rules) in heard {
            let _ = self.adopt_list(version, nodes, rules).await;
        }
        if looked {
            self.looked.store(true, Ordering::Release);
        }
        looked
    }

    /// Records that the node has handed off and fetched everything under the list of
    /// `version`, unless a newer list was adopted meanwhile.
    async fn record_handed_off(&self, version: u64) -> Result<()> {
        let _g = self.adopting.lock().await;
        let m = self.members();
        if m.version == version {
            // (settled: the lists before it are done with, OwnedLists `Settle`)
            self.save_placement(&m, true, &[])?;
            self.since.lock().clear();
            self.old_peers.lock().clear();
            self.handed_off.store(true, Ordering::Release);
        }
        Ok(())
    }

    /// A newer list of nodes that places streams as the node's list does (`adopt_list`).
    pub async fn adopt(&self, version: u64, nodes: Vec<Member>) -> Result<bool> {
        let rules = self.members().rules.clone();
        self.adopt_list(version, nodes, rules).await
    }

    fn save_placement(&self, m: &Members, handed_off: bool, since: &[Listed]) -> Result<()> {
        let f = PlacementFile {
            format: PLACEMENT_FORMAT,
            version: m.version,
            nodes: m.nodes.clone(),
            rules: m.rules.clone(),
            handed_off,
            since: since.to_vec(),
        };
        let db = self.local.store.db();
        db.set_placement(&serde_json::to_vec_pretty(&f)?)
    }

    /// Hands off the streams this node holds and is no longer a node of, and gives up those
    /// their nodes now hold whole (the Placement model in crates/models/src/mesh_b.rs, VouchFor and Release). Returns how
    /// many it gave up, and what stood in the way of the others: they are tried again by the
    /// next pass.
    pub async fn hand_off(&self) -> (u64, Vec<String>) {
        let _g = self.repair_lock.lock().await;
        // (a fenced node releases nothing, nor checkpoints or writes the placement: it waits
        // for its restart; checked under the lock, so a fence set during a repair pass holds)
        if self.local.is_fatal() {
            let me = mask(&[self.local.cfg.id]);
            self.hand_off_waits.store(me, Ordering::Release);
            return (
                0,
                vec!["the storage is fenced: nothing is handed off".into()],
            );
        }
        // which they are: every stream is looked at once after the list changed (a read of
        // every dormant stream's summary), not by every pass
        let version = self.members().version;
        if self.look.swap(false, Ordering::AcqRel) {
            let held = self
                .local
                .store
                .frontiers(None)
                .into_iter()
                .map(|f| f.log.stream);
            let held: BTreeSet<String> = held.filter(|s| !self.holds(s)).collect();
            self.leaving.lock().extend(held);
        }
        let leaving: Vec<String> = self.leaving.lock().iter().cloned().collect();
        let (mut gave, mut errors, mut waits) = (0, vec![], 0u32);
        for stream in leaving {
            // (a newer list may have made the stream this node's again)
            let done = match self.holds(&stream) {
                true => Ok(true),
                false => self.hand_off_stream(&stream, version).await,
            };
            // (not done: a write of it is in flight, or it changed meanwhile; the next pass)
            waits |= hand_off_waits(&done, self.local.cfg.id);
            match done {
                Ok(done) => {
                    if done {
                        gave += !self.holds(&stream) as u64;
                        self.leaving.lock().remove(&stream);
                    }
                }
                Err(e) => errors.push(format!("handing off stream {stream:?}: {e:#}")),
            }
        }
        self.hand_off_waits.store(waits, Ordering::Release);
        self.released.fetch_add(gave, Ordering::Relaxed);
        for e in &errors {
            tracing::warn!("{e}");
        }
        // all handed off and every peer followed under this list: a restart need not look or
        // follow again. Written once, after a checkpoint: what the store gave up and where
        // it stands in its peers' logs is on disk before the file says so
        let done = self.members().version == version
            && self.leaving.lock().is_empty()
            && !self.look.load(Ordering::Acquire)
            && self.followed.load(Ordering::Acquire);
        // (and every peer goes by this list or a newer one: one that settled acknowledges by
        // its list alone, and a reader going by a peer's older list must find what it
        // acknowledged, Placement rule `settle_waits`, MC_move_end_settle_early)
        if done && !self.handed_off.load(Ordering::Acquire) && self.peers_go_by(version).await {
            let saved = async {
                self.local.checkpoint().await?;
                self.record_handed_off(version).await
            };
            if let Err(e) = saved.await {
                errors.push(format!("the placement: {e:#}"));
            }
        }
        (gave, errors)
    }

    /// The controller's own loop, if `replace_after_ms` is set: a probe, then `replace`, every
    /// repair interval, for as long as the node is held. Apart from repair: whether a peer
    /// answers is not how long a repair pass takes.
    pub fn spawn_controller(self: &Arc<Self>) {
        if self.local.cfg.replace_after_ms.is_none() {
            return;
        }
        let node = Arc::downgrade(self);
        let every = Duration::from_millis(self.local.cfg.repair_interval_ms.max(50));
        tokio::spawn(async move {
            while let Some(n) = async {
                tokio::time::sleep(every).await;
                node.upgrade()
            }
            .await
            {
                n.probe().await;
                n.replace().await;
            }
        });
    }

    /// The controller's probe (the Replace model in crates/models/src/mesh_b.rs, the deciders' view): asks every peer of
    /// the list for its list at once, and notes when each answers, what it goes by and whether
    /// it has settled, or that it missed this probe. Apart from the repair pass, so a peer's
    /// fetch or another's timeout never ages the others' answers.
    pub async fn probe(&self) {
        let m = self.members();
        let asks = m.peers.iter().map(|p| async move {
            let f = self.peer_control(p, &Control::Placement).await;
            let answer = f.ok().and_then(|f| serde_json::from_slice(&f.body).ok());
            (p.cfg.id, answer)
        });
        for (id, answer) in futures::future::join_all(asks).await {
            // (the list a peer goes by, adopted once `heard` is let go)
            let list = {
                let mut heard = self.heard.lock();
                let h = heard.entry(id).or_insert(Heard {
                    at: self.local.started,
                    list: (0, 0),
                    settled: false,
                    waits: 0,
                    missed: 0,
                });
                match answer {
                    Some(ControlResp::Placement {
                        version,
                        nodes,
                        rules,
                        settled,
                        waits,
                    }) => {
                        *h = Heard {
                            at: crate::clock::now(),
                            list: rank(version, &nodes, &rules),
                            settled,
                            waits: mask(&waits),
                            missed: 0,
                        };
                        Some((version, nodes, rules))
                    }
                    _ => {
                        h.missed += 1;
                        None
                    }
                }
            };
            if let Some((version, nodes, rules)) = list {
                let _ = self.adopt_list(version, nodes, rules).await;
            }
        }
    }

    /// The controller (docs/ARCHITECTURE.md, "Replacing a node that stays unreachable";
    /// the Replace model in crates/models/src/mesh_b.rs), after each probe. Every node goes by the list the control
    /// plane gave last, if it is newer than its own (Publish: the leader may stop before any
    /// peer had it to pass on). The leader, if `replace_after_ms` is set, replaces the node
    /// `replacement` names: it commits the list without it (`Command::Replace`, refused if
    /// another leader gave one from a newer list) and goes by it; the others pull it, and the
    /// hand-off and repair of any new list bring each stream back to its copies.
    pub async fn replace(&self) {
        let (Some(grace), Some(c)) = (self.local.cfg.replace_after_ms, self.consensus.get()) else {
            return;
        };
        if let Some(l) = self.plane.state().list() {
            let _ = (self.adopt_list(l.version, l.nodes.clone(), l.rules.clone())).await;
        }
        let m = self.members();
        if !decides(m.version, m.member, c.leader(), self.local.cfg.id) {
            return;
        }
        let list = rank(m.version, &m.nodes, &m.rules);
        let now = crate::clock::now();
        let heard = self.heard.lock().clone();
        let mine = Heard {
            at: now,
            list,
            settled: self.handed_off.load(Ordering::Acquire),
            waits: self.waits(),
            missed: 0,
        };
        let grace = Duration::from_millis(grace);
        let gone = replacement(
            self.local.cfg.id,
            &m.nodes,
            &m.rules,
            list,
            &heard,
            self.local.started,
            now,
            grace,
        );
        // (and the leader itself: one that waits for the node gone as its peers do)
        let Some(gone) = gone.filter(|&x| settles(&mine, list, x)) else {
            return;
        };
        let nodes: Vec<Member> = m.nodes.iter().filter(|n| n.id != gone).cloned().collect();
        let command = crate::control::Command::Replace {
            from: m.version,
            nodes: nodes.clone(),
            rules: m.rules.clone(),
        };
        // refused (a list was given from a newer one), or no leader took it in time
        let took = c.propose(command).await;
        let took = took.unwrap_or_else(|e| Err(format!("no leader took it: {e:#}")));
        if let Err(why) = took {
            tracing::warn!("node {gone} is not replaced: {why}");
            return;
        }
        self.replaced.fetch_add(1, Ordering::Relaxed);
        let version = m.version + 1;
        tracing::warn!(
            node = gone,
            version,
            "node {gone} did not answer for {grace:?}: every node goes by the list without it"
        );
        let _ = self.adopt_list(version, nodes, m.rules.clone()).await; // (one it cannot go by: logged there)
    }

    /// Hands one stream off to its nodes: each is asked which of the batches this node holds
    /// it lacks, and is handed those; then the stream is given up, if it is still what was
    /// handed off (`Store::release`). False: not yet (a write of it is in flight, or it
    /// changed meanwhile).
    async fn hand_off_stream(&self, stream: &str, version: u64) -> Result<bool> {
        let Some(found) = self.local.store.held(stream) else {
            return Ok(false);
        };
        let peers = self.holders(stream);
        anyhow::ensure!(!peers.is_empty() || found.0 == 0, "it has no node");
        for f in self.local.store.frontiers(Some(stream)) {
            let mut from = 0;
            loop {
                let page = self.local.store.ids(&f.log, from, HAND_OFF_PAGE);
                let page = page.map_err(anyhow::Error::msg)?;
                let Some(last) = page.last() else { break };
                from = last.0 + last.1 as u64;
                let ask = Control::Lacks {
                    log: f.log.clone(),
                    batches: page.iter().map(|b| (b.0, b.2)).collect(),
                };
                for p in &peers {
                    let answer = self.peer_control(p, &ask).await;
                    let answer = answer.context(PeerFailed(p.cfg.id))?;
                    let answer: ControlResp = serde_json::from_slice(&answer.body)?;
                    let seqs = answer.lacks().context("not an answer to what it lacks")?;
                    // several at a time: the node's log commits them together, where one
                    // after another each waited for an fsync of its own
                    let hand = |first_seq| {
                        let id = BatchId {
                            log: f.log.clone(),
                            first_seq,
                        };
                        async move {
                            let b = self
                                .local
                                .store
                                .get(&id)
                                .context("a batch it held is gone")?;
                            // (unfenced, as repair: the node may hold a newer epoch of its
                            // writer, and this one may be acknowledged)
                            let (kind, body) =
                                replicate::replicate_one(self.local.cfg.id | HANDOFF, &b);
                            let ack = self.peer_call(p, kind, body).await;
                            let ack = Ack::decode(ack.context(PeerFailed(p.cfg.id))?.body)?;
                            let took = ack.confirms(b.ident(), p.cfg.id);
                            anyhow::ensure!(took, "node {} did not take {id:?}: {ack:?}", p.cfg.id);
                            Ok(())
                        }
                    };
                    let mut handed = futures::stream::iter(seqs.into_iter().map(hand))
                        .buffer_unordered(HAND_OFF_AT_ONCE);
                    while let Some(took) = handed.next().await {
                        took?;
                    }
                }
            }
        }
        // an owned stream's copy after its batches: each node says it holds what it took
        // (`LocalNode::handed_copy`). One fenced at a newer owner keeps its own.
        if let Some(own) = self.local.handed_copy(stream)? {
            for p in &peers {
                let answer = self.peer_control(p, &own).await;
                let answer = answer.context(PeerFailed(p.cfg.id))?;
                let answer: ControlResp = serde_json::from_slice(&answer.body)?;
                let keeps = |r: &Refused| matches!(r, Refused::Fenced(_) | Refused::Deleted(_));
                let took = matches!(&answer, ControlResp::Copy { refused, .. } if refused.as_ref().is_none_or(keeps));
                let id = p.cfg.id;
                anyhow::ensure!(took, "node {id} took no copy of {stream:?}: {answer:?}");
            }
        }
        // by the list the vouches were asked under (the Placement model in crates/models/src/mesh_b.rs: Learn voids
        // them): a newer one may have made the stream this node's again, and a batch it
        // took since was vouched for by no one. No list is adopted while this looks.
        // (a release renews this node's `asker` before it lets a list in: one that gives the
        // stream back is repaired from its peers' start, and no repair runs till this pass
        // ends, `repair_lock`)
        let gave = {
            let _g = self.adopting.lock().await;
            // (nor fenced while it waited on its peers: nothing more changes on its disk)
            let gives =
                self.members().version == version && !self.holds(stream) && !self.local.is_fatal();
            // (and an owned stream's copy, before a list can give it back: OwnedLists. First:
            // a copy that says it holds none outranks no one, whatever the node still holds;
            // one that failed to store, or a crash before it, leaves the batches it vouches for)
            if gives {
                self.local.released(stream).await?;
            }
            let gave = gives && self.local.store.release(stream, found);
            self.gave_up.fetch_add(gave as u64, Ordering::AcqRel);
            gave
        };
        if gave {
            // what the node keeps of the stream outside its log
            if let Some(d) = self.local.dedup.lock().as_mut() {
                d.forget(stream);
            }
            if let Some(m) = self.local.compact.lock().get_mut(stream) {
                m.clear();
            }
        }
        Ok(gave)
    }

    /// The peers this node hands a batch of the stream it accepted: the stream's other nodes.
    /// A record of the nodes' own goes to one peer per failure domain other than this
    /// node's, up to `target_copies - 1` of them (repair takes it to the rest).
    fn targets(&self, stream: &str) -> Vec<Arc<Peer>> {
        if !stream.starts_with("__") {
            return self.holders(stream);
        }
        let m = self.members();
        let mut seen = HashSet::from([m.domain.clone()]);
        let mut out = Vec::new();
        for p in &m.peers {
            if out.len() + 1 >= m.rules.target_copies as usize {
                break;
            }
            if seen.insert(p.cfg.domain.clone()) {
                out.push(p.clone());
            }
        }
        out
    }

    /// A request from `ident` about `stream` goes to one of the stream's nodes: this node
    /// does not hold it. A peer's request is answered here whatever it is about: a peer asks
    /// for what this node has (repair, a delete's count), and a request it passed on is not
    /// passed on again.
    fn passes_on(&self, ident: Ident, stream: &str) -> bool {
        !matches!(ident, Ident::Peer(..)) && !self.holds(stream)
    }

    /// Passes a request about a stream this node does not hold to one of the stream's nodes,
    /// the first that answers, and returns its answer as it is; an answer `next` says is none
    /// (an append's unknown outcome) goes to the stream's next node, and is the answer if
    /// none has a better one. An error: none answered. `once`: a request to be applied at
    /// most once goes to the first node that takes the dial and to no other, as
    /// `MeshClient::once` sends it (icecore-models `deletes/Asked`, rule Once).
    async fn forward(
        &self,
        stream: &str,
        kind: Kind,
        body: Bytes,
        next: impl Fn(&Frame) -> bool,
        once: bool,
    ) -> Result<Frame> {
        self.forwarded.fetch_add(1, Ordering::Relaxed);
        let mut last = Err(anyhow::anyhow!("stream {stream:?} has no node"));
        for p in self.holders(stream) {
            // (a node that does not take the dial was sent nothing)
            if once && let Err(e) = self.peer_client(&p).await {
                last = Err(e.context(format!("node {}", p.cfg.id)));
                continue;
            }
            match self.peer_raw(&p, kind, body.clone()).await {
                Ok(f) if !next(&f) => return Ok(f),
                Ok(f) => last = Ok(f),
                Err(e) => {
                    // (`peer_raw` dropped its connection if it failed, and only that one: the
                    // next request dials, and a node that does not take the dial is left alone
                    // for a moment by `peer_client`; icecore-models `peer_link`)
                    if once {
                        let id = p.cfg.id;
                        return Err(e.context(format!(
                            "outcome unknown: node {id} was sent the request and did not answer"
                        )));
                    }
                    if last.is_err() {
                        last = Err(e.context(format!("node {}", p.cfg.id)));
                    }
                }
            }
        }
        last.map_err(|e| e.context(format!("none of stream {stream:?}'s nodes answered")))
    }
}

impl Node {
    pub async fn append(self: &Arc<Self>, copies: u8, bytes: Bytes) -> Ack {
        let targets = match Batch::stream_of(&bytes).map(std::str::from_utf8) {
            Some(Ok(stream)) => self.targets(stream),
            _ => vec![], // (it does not parse: rejected below)
        };
        self.append_to(copies, bytes, targets).await
    }

    /// Accepts a batch: this node's copy, and one on each of `targets`, acknowledged at
    /// `copies` of them in distinct failure domains (`icecore_append_seconds` times it).
    async fn append_to(self: &Arc<Self>, copies: u8, bytes: Bytes, targets: Vec<Arc<Peer>>) -> Ack {
        let t = crate::clock::now();
        let (ack, dup) = self.append_timed(copies, bytes, targets).await;
        self.local.appended(&ack, dup, t);
        ack
    }
}

impl Node {
    /// A peer holds other bytes than `ours` under its identity (this node was down while they
    /// were acknowledged, then a writer reused the identity here). Repair cannot
    /// see this: the frontiers agree. If a strict majority of the stream's nodes hold one other batch
    /// there, that batch is logged as a replacement and takes ours' place.
    /// Limitation: a majority of nodes, so an ack at `copies` > n/2 always wins (2 of 3); a crash
    /// before it settles leaves the conflict, which a per-log content digest in repair would find
    /// (the Replication model's `repair_compares`, mesh/MC_contested_restart).
    async fn yield_to_majority(&self, ours: &Batch) -> Result<()> {
        let ask = Control::Fetch {
            ids: vec![ours.id.clone()],
        };
        let peers = self.holders(&ours.id.log.stream);
        // (a node off the stream's list, its batches not handed off yet, is none of its
        // nodes: it counted itself, and two of three were no majority of four, the review of
        // an earlier change, L3)
        let mine = self.holds(&ours.id.log.stream);
        let mut held: Vec<Batch> = vec![];
        for p in &peers {
            if let Ok(f) = self.peer_control(p, &ask).await
                && f.kind == Kind::Batches
                && !f.body.is_empty()
            {
                held.push(Batch::parse(f.body.slice(4..))?);
            }
        }
        let n = peers.len() + usize::from(mine);
        // its own copy counts: the majority's bytes may be this node's, which settles it
        // (the Replication model's `own_majority`: `replace_with` refuses a node's own bytes)
        if mine {
            held.push(ours.clone());
        }
        let Some(theirs) = held
            .iter()
            .find(|b| 2 * held.iter().filter(|x| x.ident() == b.ident()).count() > n)
        else {
            bail!("no batch is held by a majority of {n} nodes");
        };
        if theirs.ident() == ours.ident() {
            return Ok(());
        }
        self.local.replace_with(theirs).await?;
        tracing::warn!(
            "{:?}: replaced bytes a majority does not hold with theirs",
            ours.id
        );
        Ok(())
    }

    /// A peer answered Conflict to `ours`: served to no reader until a majority settles it
    /// (`LocalNode::contest`), tried now and again on each repair pass (`settle_contested`).
    pub(super) async fn contested(&self, ours: &Batch) {
        self.local.contest(ours);
        match self.yield_to_majority(ours).await {
            Ok(()) => self.local.settle(&ours.id),
            Err(e) => tracing::warn!("conflict at {:?} unresolved: {e}", ours.id),
        }
    }

    /// Tries again each contested batch (the Replication model's `contested_retry`: a yield
    /// that found no majority, a partition or a peer down, is never tried again otherwise, and
    /// the batch would be hidden, or before it served, for good). One this node no longer
    /// holds (replaced, retention) is settled too.
    /// Limitation: `CONTESTED_PER_PASS` a pass, each asking every holder (a peer down costs its
    /// timeout): a pass under a partition is bounded; the rest wait for the next. Each pass
    /// starts where the last stopped (the review of an earlier change, M1: the set's order is the same each
    /// pass, and 16 that never settle hid every one past them for good): while the set holds,
    /// each is tried within one pass in 16.
    async fn settle_contested(&self) {
        let mut all = self.local.contested();
        if all.is_empty() {
            return;
        }
        let from = self
            .contested_from
            .fetch_add(CONTESTED_PER_PASS, Ordering::Relaxed);
        let start = from % all.len();
        all.rotate_left(start);
        for (id, ident) in all.into_iter().take(CONTESTED_PER_PASS) {
            let ours = self.local.store.get(&id).filter(|b| b.ident() == ident);
            // (one it knows acknowledged is never in the set: `contest` and `settle_due` skip it)
            let settled = match ours {
                Some(b) => self.yield_to_majority(&b).await,
                None => Ok(()),
            };
            match settled {
                Ok(()) => self.local.settle(&id),
                Err(e) => tracing::debug!("conflict at {id:?} unresolved: {e}"),
            }
        }
    }
}

impl Node {
    /// Logs in the place of `id`'s copy here (at `lsn`), which does not read, the bytes a peer
    /// holds of it, if they are those this node acknowledged (the Scrub model, Restore:
    /// `same_ident`). Till then the damaged copy stays where it is (`keep_until_replaced`): it
    /// is what this node answered for, and a read of it fails rather than finding nothing.
    async fn restore(&self, id: &BatchId, lsn: u64) -> Result<()> {
        let ask = Control::Fetch {
            ids: vec![id.clone()],
        };
        // (why each peer that could not be asked was not: one down, or whose copy does not
        // read either, is not one that does not hold the bytes)
        let mut unasked = vec![];
        for p in self.holders(&id.log.stream) {
            // (a peer whose copy does not read either answers an error: Store::try_get)
            let f = match self.peer_control(&p, &ask).await {
                Ok(f) => f,
                Err(e) => {
                    unasked.push(format!("node {}: {e:#}", p.cfg.id));
                    continue;
                }
            };
            if f.kind != Kind::Batches || f.body.len() <= 4 {
                continue;
            }
            let theirs = Batch::parse(f.body.slice(4..))?;
            if self.local.restore_with(lsn, theirs).await? {
                return Ok(());
            }
        }
        match unasked.is_empty() {
            true => bail!("no peer holds the bytes this node acknowledged"),
            false => bail!("no peer answered with them ({})", unasked.join("; ")),
        }
    }
}

impl Node {
    /// Anti-entropy: pull every batch a peer made durable since our cursor that
    /// we lack. Peers' inventories are their local WAL order, so after a
    /// restart (cursor 0) this is a full scan, otherwise an incremental tail.
    pub async fn repair_pass(&self) -> (u64, Vec<String>) {
        let _g = self.repair_lock.lock().await;
        self.look(false).await;
        let mut fetched = 0;
        let mut errors = Vec::new();
        let m = self.members();
        let mut waits = 0u32;
        for p in &m.peers {
            self.resend_unconfirmed(p).await;
            match self.repair_peer(p).await {
                Ok(n) => fetched += n,
                Err(e) => {
                    waits |= mask(&[p.cfg.id]);
                    errors.push(format!("peer {}: {e}", p.cfg.id));
                }
            }
        }
        self.settle_contested().await;
        // (what it heard of its config's list, recorded once it agrees: `agreed`)
        self.config_agrees();
        // (a node on its config's list that hears none of that list's nodes says so once: it
        // says nothing more of any read till it does, `config_agrees`)
        let alone = m.version == 0
            && m.nodes.len() > 1
            && !m
                .peers
                .iter()
                .any(|p| self.peer_lists.lock().contains_key(&p.cfg.id));
        if alone && !self.said_alone.swap(true, Ordering::AcqRel) {
            tracing::warn!(
                "this node goes by its config's list of {} nodes and hears none of the others: \
                 it says nothing more of any read till a majority of them go by the same list \
                 (a node added to a cluster names the cluster's nodes in its config)",
                m.nodes.len()
            );
        }
        // every peer followed to its end under one list (`hand_off` records it once the
        // store's checkpoint has the positions), and the copies of the owned streams new here
        if errors.is_empty() && self.members().version == m.version {
            match self.pull_copies().await {
                Ok(()) => self.followed.store(true, Ordering::Release),
                Err(e) => {
                    waits |= mask(&[self.local.cfg.id]);
                    errors.push(format!("{e:#}"));
                }
            }
        }
        self.repair_waits.store(waits, Ordering::Release);
        (fetched, errors)
    }

    /// Follows the peer's log from where the last pass stopped (`Control::Inventory`): compares
    /// the frontiers of the logs it wrote since with ours and fetches only where it holds
    /// sequences we lack. A pass costs O(what the peer logged since), not O(logs): a dormant
    /// stream is not read unless the peer wrote to it. After a peer's restart its log may have
    /// lost an unsynced tail (write caching) and logged other records at those LSNs: the peer
    /// answers from where its log ended when it opened (`rejoin`). This node's position in each
    /// peer's log is in its checkpoint: a new data directory follows every peer from its start.
    async fn repair_peer(&self, p: &Peer) -> Result<u64> {
        // the peer's list of nodes, if it is newer (a node the operator's `place` did not
        // reach learns of the list here; a peer of a version without lists answers an error)
        // (and which list it goes by, `config_agrees`: one that did not answer, none)
        let said = self.peer_control(p, &Control::Placement).await;
        let said = said.ok().and_then(|f| serde_json::from_slice(&f.body).ok());
        let key = match &said {
            Some(ControlResp::Placement {
                version,
                nodes,
                rules,
                ..
            }) => Some(list_key(*version, nodes, rules)),
            _ => None,
        };
        match key {
            Some(k) => self.peer_lists.lock().insert(p.cfg.id, k),
            None => self.peer_lists.lock().remove(&p.cfg.id),
        };
        if let Some(ControlResp::Placement {
            version,
            nodes,
            rules,
            ..
        }) = said
        {
            let _ = self.adopt_list(version, nodes, rules).await; // (one it cannot go by: logged there)
        }
        let id = p.cfg.id;
        let version = self.members().version;
        let (mut incarnation, mut from) = self.local.store.peer(id).unwrap_or((0, 0));
        let mut fetched = 0;
        loop {
            let req = Control::Inventory {
                from,
                max: INVENTORY_RECORDS,
                incarnation,
                format: INVENTORY_FORMAT,
                asker: self.asker(),
            };
            let f = self.peer_control(p, &req).await?;
            let inv = Inventory::decode(&f.body)?;
            self.confirm(id, &inv.logs);
            fetched += self.fetch_missing(p, inv.logs).await?;
            (incarnation, from) = (inv.incarnation, inv.next);
            {
                // (a list adopted meanwhile put the node back at the start of its peers'
                // logs: that is not overwritten with where this pass got to)
                let _g = self.adopting.lock().await;
                if self.members().version == version {
                    self.local.store.set_peer(id, incarnation, from);
                }
            }
            if from >= inv.end {
                return Ok(fetched);
            }
        }
    }

    /// Fetches from the peer what its frontiers `theirs` hold that ours lack (from our
    /// contiguous end on).
    async fn fetch_missing(&self, p: &Peer, theirs: Vec<Frontier>) -> Result<u64> {
        let mut fetched = 0;
        for t in theirs {
            // (the Placement model in crates/models/src/mesh_b.rs, Confine: a peer's log holds streams this node does not)
            if !self.holds(&t.log.stream) {
                continue;
            }
            // from the first sequence we lack up to the peer's high (nothing, if we lack none)
            let mut from = self.local.store.frontier(&t.log).contiguous;
            while from < t.high {
                // (with when each was accepted, which it is logged with here: not when repair
                // takes it)
                let req = Control::FetchLog {
                    log: t.log.clone(),
                    from_seq: from,
                    max_bytes: 4 << 20,
                    times: true,
                    end: None,
                };
                let f = self.peer_control(p, &req).await?;
                let (times, all) = match f.kind {
                    Kind::TimedBatches => decode_timed_batches(f.body)?,
                    k => anyhow::bail!("unexpected fetch response {k:?}"),
                };
                let mut body = &all[..];
                let mut end = from;
                let mut page = Vec::new();
                for i in 0.. {
                    if body.len() < 4 {
                        break;
                    }
                    let n = u32::from_le_bytes(body[..4].try_into().unwrap()) as usize;
                    anyhow::ensure!(body.len() >= 4 + n, "a fetch's batches cut short");
                    let mut b = Batch::parse(all.slice_ref(&body[4..4 + n]))?;
                    b.accept_ms = times.get(i).copied().filter(|&t| t > 0);
                    body = &body[4 + n..];
                    end = end.max(b.end_seq());
                    // (HoldArena: not one whose arena's start this node has trimmed)
                    #[cfg(feature = "agents")]
                    if self.local.orphan(&b) {
                        continue;
                    }
                    page.push(b);
                }
                // (the write gate's floor, crates/models/src/gate.rs `repair_floor`: the page,
                // counted whole as it is written, must leave what retention needs to free any)
                let bytes = page.iter().map(|b| b.bytes.len() as u64).sum();
                let Some(_taken) = self.local.gate.repair(bytes) else {
                    anyhow::bail!(
                        "the disk is under the write gate's floor: repair waits for room"
                    );
                };
                // the page's batches go to the log together: one group commit, not one each.
                // Every batch that was stored has its dedup ids recorded, whichever failed
                let stored = futures::future::join_all(
                    page.iter().map(|b| self.local.store_local(b, false)),
                );
                let mut failed = None;
                let stored =
                    (stored.await.into_iter()).map(|r| r.map_err(|e| failed.get_or_insert(e)).ok());
                for (b, r) in page.iter().zip(stored).filter_map(|(b, r)| Some((b, r?))) {
                    match r {
                        Local::Stored => {
                            fetched += 1;
                            p.fetched_bytes
                                .fetch_add(b.bytes.len() as u64, Ordering::Relaxed);
                            self.local.count(&b.id.log.stream, |c| {
                                c.replicated_events += b.kept();
                                c.replicated_bytes += b.bytes.len() as u64;
                            });
                            // as a replica records the ids the origin kept: a node that got the
                            // batch only by repair dedups its events too. Limitation: its ids count
                            // from the repair, so an old batch's are kept up to a window too long
                            // (not one past a gap its writer's newer epoch left: never read)
                            let stranded = self.local.store.stranded(&b.id);
                            if let Some(d) = self.local.dedup.lock().as_mut().filter(|_| !stranded)
                            {
                                let ds: Vec<u64> = digests(b).into_iter().map(|(_, h)| h).collect();
                                d.record(&b.id.log.stream, &ds, now_s());
                            }
                        }
                        // (what this node forgot is a peer's to keep, not missing here)
                        Local::Duplicate | Local::Expired(_) => {}
                        Local::Conflict(e) | Local::Closed(e) => {
                            tracing::error!("repair conflict from peer {}: {e}", p.cfg.id)
                        }
                    }
                }
                failed.map_or(Ok(()), Err)?;
                if end == from {
                    break;
                }
                from = end;
            }
        }
        Ok(fetched)
    }
}

impl Node {
    pub async fn spawn_listeners(self: &Arc<Self>) -> Result<()> {
        self.listen(None).await
    }

    /// Starts the control plane and the archive's passes, then the node's listeners
    /// (`LocalNode::listen`).
    pub async fn listen(self: &Arc<Self>, metrics: Option<std::net::TcpListener>) -> Result<()> {
        if self.local.cfg.control {
            self.open_control().await?;
        }
        // the off-site archive: passes of their own, which nothing waits for (a node opened
        // without its listeners, as a restore's, archives nothing)
        if let Some(every) = self.archive.as_ref().map(|a| a.interval) {
            let node = Arc::downgrade(self);
            tokio::spawn(async move {
                while let Some(node) = node.upgrade() {
                    if let Err(e) = node.archive_pass().await {
                        tracing::warn!("archive: {e:#}; the next pass goes on from there");
                    }
                    drop(node);
                    tokio::time::sleep(every).await;
                }
            });
        }
        self.local.listen(metrics).await
    }

    /// SIGTERM's drain (icecore-node's `sigterm`): `LocalNode::drain`, and meanwhile the
    /// archive and the export handed on (`Archive::leave`) and the control plane left
    /// (`Consensus::leave`: its peers no longer reach it, so it hands on its leadership and
    /// stops its part). A node holds no owned stream's owner (its clients do): it answers the
    /// owners' requests it took, as any other.
    pub async fn drain(&self) -> Result<()> {
        let leave = async {
            let left = self.archive.as_ref().map(|a| a.leave(self.local.cfg.id));
            if let Some(Err(e)) = futures::future::OptionFuture::from(left).await {
                tracing::warn!("archive: a heartbeat is left to lapse: {e:#}");
            }
        };
        let control = async {
            if let Some(c) = self.consensus.get() {
                c.leave().await;
            }
        };
        tokio::join!(self.local.drain(), leave, control).0
    }

    /// `LocalNode::shutdown`, with the control plane stopped after the listeners and before
    /// the WAL closes.
    pub async fn shutdown(&self) {
        self.local.stop();
        if let Some(c) = self.consensus.get() {
            c.shutdown().await;
        }
        self.local.shutdown().await;
    }

    /// `LocalNode::commit_position`.
    pub async fn commit_position(&self, group: &str, stream: &str, cursor: &Cursor) -> Result<()> {
        self.local.commit_position(group, stream, cursor).await
    }
}

impl ext::Ext for Node {
    fn domain(&self) -> String {
        self.members().domain.clone()
    }

    fn members(&self) -> Vec<u32> {
        let m = self.members();
        let peers = m.peers.iter().map(|p| p.cfg.id);
        std::iter::once(self.local.cfg.id).chain(peers).collect()
    }

    fn peer_owner(self: Arc<Self>, id: u32, c: Control) -> BoxFuture<'static, Result<Frame>> {
        Box::pin(async move {
            let m = self.members();
            let p = (m.peers.iter().find(|p| p.cfg.id == id).cloned())
                .with_context(|| format!("node {id} is no peer"))?;
            // (an owner's request names its node, which it dials whatever an earlier dial
            // said, as an SDK's owner did: a node just restarted answers it; and a peer that
            // does not take the dial was sent nothing)
            *p.down_until.lock() = None;
            if let Err(e) = self.peer_client(&p).await {
                return Err(crate::client::NotSent(e).into());
            }
            let (kind, body) = match c {
                Control::Own {
                    stream,
                    epoch,
                    log,
                    batch: Some(batch),
                    gone,
                    acked,
                    ckpt,
                } if p.speaks.load(Ordering::Relaxed) >= OWNER_PROTOCOL => {
                    let own = Control::Own {
                        stream,
                        epoch,
                        log,
                        batch: None,
                        gone,
                        acked,
                        ckpt,
                    };
                    (Kind::Owner, encode_owner(&OwnerReq::Peer { own }, &batch))
                }
                c => (Kind::Control, Bytes::from(serde_json::to_vec(&c)?)),
            };
            self.peer_raw(&p, kind, body).await
        })
    }

    fn holds(&self, stream: &str) -> bool {
        Node::holds(self, stream)
    }

    fn majority(&self) -> u8 {
        Node::majority(self)
    }

    fn append(self: Arc<Self>, copies: u8, bytes: Bytes) -> BoxFuture<'static, Ack> {
        Box::pin(async move { Node::append(&self, copies, bytes).await })
    }

    fn streams(
        self: Arc<Self>,
        q: (String, String, u32),
        here: (Vec<String>, bool),
    ) -> BoxFuture<'static, Result<(Vec<String>, bool)>> {
        Box::pin(async move { self.streams_of_all(q, here).await })
    }

    fn durable(&self, batch: &Batch) {
        let Some(a) = &self.archive else { return };
        if batch.id.log.stream == FLOORS {
            for (stream, _, at) in floors_in(batch) {
                a.note_deleted(&stream, at);
            }
        } else if !batch.id.log.stream.starts_with("__") {
            a.note(&batch.id.log);
        }
    }

    fn retained(&self) {
        self.forget_gone();
    }

    fn unready(&self) -> Option<&'static str> {
        let stopped = self.consensus.get().is_some_and(|c| c.stopped());
        stopped.then_some("control plane stopped")
    }

    fn class(&self, stream: &str) -> Option<StreamConfig> {
        let class = self
            .local
            .cfg
            .control
            .then(|| self.plane.state().class(stream))??;
        // (a tenant's audit stream is kept as long as its streams, as plain events)
        let plain = self.local.cfg.audit && crate::control::is_audit(stream.as_bytes());
        Some(StreamConfig {
            retention_ms: class.retention_ms,
            extents: class.extents && !plain,
            // (on a node with no store nothing of the class is put, and nothing dropped)
            tier: class.tier && !plain,
            remote_retention_ms: class.remote_retention_ms,
            ..Default::default()
        })
    }

    fn class_unknown(&self, stream: &str) -> bool {
        Node::class_unknown(self, stream)
    }

    fn passes_on(&self, ident: Ident, stream: &str) -> bool {
        Node::passes_on(self, ident, stream)
    }

    fn unsettled(&self, stream: &str) -> bool {
        !self.looked.load(Ordering::Acquire) || self.gained(stream) || !self.config_agrees()
    }

    fn look(self: Arc<Self>) -> BoxFuture<'static, bool> {
        Box::pin(async move { Node::look(&self, true).await })
    }

    fn peer_holds(&self, peer: u32, stream: &str) -> bool {
        self.holders(stream).iter().any(|p| p.cfg.id == peer)
    }

    fn forward(
        self: Arc<Self>,
        stream: String,
        kind: Kind,
        body: Bytes,
        once: bool,
    ) -> BoxFuture<'static, Result<Frame>> {
        Box::pin(async move {
            match kind {
                Kind::Append => Node::forward(&self, &stream, kind, body, ack_unknown, once).await,
                _ => Node::forward(&self, &stream, kind, body, |_| false, once).await,
            }
        })
    }

    fn relay_feed(
        self: Arc<Self>,
        stream: String,
        req: Frame,
        ident: Ident,
        tx: Out,
    ) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            let traffic = self.local.traffic(ident);
            Node::relay_feed(&self, &stream, req, ident, traffic, tx).await
        })
    }

    fn relay_many(
        self: Arc<Self>,
        req_id: u64,
        ident: Ident,
        tx: Out,
        changes: tokio::sync::mpsc::Receiver<SubscribeMany>,
    ) -> BoxFuture<'static, Option<String>> {
        Box::pin(async move {
            let traffic = self.local.traffic(ident);
            Node::relay_many(&self, req_id, ident, traffic, tx, changes).await
        })
    }

    fn key(&self, token: &str) -> Option<Ident> {
        let k = Presented::parse(token, crate::control::digest)?;
        let taken = self.plane.scope(&k, crate::store::now_ms());
        taken.map(|_| Ident::Key(k))
    }

    fn scope(&self, key: &Presented) -> Option<Scope> {
        self.plane.scope(key, crate::store::now_ms())
    }

    fn admit_rate(
        self: Arc<Self>,
        key: String,
        rate: u64,
        bytes: u64,
    ) -> BoxFuture<'static, Option<u64>> {
        Box::pin(async move { Node::admit_rate(&self, &key, rate, bytes, false).await })
    }

    fn replicate(
        self: Arc<Self>,
        batch: Bytes,
        fenced: bool,
        from: (u32, u64),
        accept: Option<u64>,
    ) -> BoxFuture<'static, Ack> {
        Box::pin(async move { Node::replicate(&self, batch, fenced, from, accept).await })
    }

    fn raft(self: Arc<Self>, from: u32, body: Bytes) -> BoxFuture<'static, Result<Bytes>> {
        Box::pin(async move {
            let c = (self.consensus.get()).context("this node keeps no control plane")?;
            c.receive(u64::from(from), body).await
        })
    }

    fn control(
        self: Arc<Self>,
        c: Control,
        ident: Ident,
    ) -> BoxFuture<'static, Result<ControlResp>> {
        Box::pin(async move { self.control_cluster(c, ident).await })
    }

    fn restore(self: Arc<Self>, id: BatchId, lsn: u64) -> BoxFuture<'static, Result<()>> {
        Box::pin(async move { Node::restore(&self, &id, lsn).await })
    }

    fn replaced(&self, log: &LogId, first_seq: u64) {
        if let Some(a) = &self.archive {
            a.note_replaced(log, first_seq);
        }
    }

    fn metrics(&self, out: &mut String) {
        if let Some(a) = &self.archive {
            a.metrics(self, out);
        }
        if let Some(e) = &self.entitlement {
            let left = e.expires_seconds(crate::store::now_ms());
            out.push_str(&format!(
                "# TYPE icecore_entitlement_expires_seconds gauge\n\
                 icecore_entitlement_expires_seconds {left}\n"
            ));
        }
        // the list of nodes the node goes by, and the streams it is handing off under it
        let (version, leaving) = (self.members().version, self.leaving.lock().len());
        let released = self.released.load(Ordering::Relaxed);
        out.push_str(&format!(
            "# TYPE icecore_placement_version gauge\nicecore_placement_version {version}\n\
             # TYPE icecore_streams_leaving gauge\nicecore_streams_leaving {leaving}\n\
             # TYPE icecore_streams_released_total counter\nicecore_streams_released_total {released}\n"
        ));
        let replaced = self.replaced.load(Ordering::Relaxed);
        out.push_str(&format!(
            "# TYPE icecore_nodes_replaced_total counter\nicecore_nodes_replaced_total {replaced}\n"
        ));
        // the peer the node's settle waits for, still on an older list (`peers_go_by`): one
        // taken out for good is forgotten once a list drops it while it is down
        let waits = self
            .settle_waits
            .lock()
            .map(|id| format!("icecore_settle_waits_for{{node=\"{id}\"}} 1\n"));
        out.push_str("# TYPE icecore_settle_waits_for gauge\n");
        out.push_str(&waits.unwrap_or_default());
        let looked = self.looked.load(Ordering::Relaxed) as u8;
        out.push_str(&format!(
            "# TYPE icecore_looked gauge\nicecore_looked {looked}\n"
        ));
        // the control plane, on a node that keeps it: how old the node's copy is and whether
        // it knows a leader (a log that failed on its disk stops both for good)
        if self.local.cfg.control {
            let asked = self.plane.asked().map(|at| crate::clock::tokio_now() - at);
            let age = asked
                .unwrap_or_else(|| crate::clock::elapsed(self.local.started))
                .as_secs_f64();
            let leader = self.consensus.get().is_some_and(|c| c.leader().is_some()) as u8;
            let me = Some(self.local.cfg.id as u64);
            let leads = self.consensus.get().is_some_and(|c| c.leader() == me) as u8;
            let rejoining = self.consensus.get().is_some_and(|c| c.rejoining()) as u8;
            let stopped = self.consensus.get().is_some_and(|c| c.stopped()) as u8;
            let pending = self.plane.state().pending().len();
            let audited = self.audited.load(Ordering::Relaxed);
            let terms = self.terms_led.load(Ordering::Relaxed);
            let dropped = self.audit_dropped.load(Ordering::Relaxed);
            let wait = (self.consensus.get().and_then(|c| c.commit_wait()))
                .map_or(0.0, |w| w.as_secs_f64());
            out.push_str(&format!(
                "# TYPE icecore_control_commit_wait_seconds gauge\n\
                 icecore_control_commit_wait_seconds {wait:.3}\n\
                 # TYPE icecore_control_confirm_age_seconds gauge\n\
                 icecore_control_confirm_age_seconds {age:.3}\n\
                 # TYPE icecore_control_leader_known gauge\nicecore_control_leader_known {leader}\n\
                 # TYPE icecore_control_leader gauge\nicecore_control_leader {leads}\n\
                 # TYPE icecore_control_rejoining gauge\nicecore_control_rejoining {rejoining}\n\
                 # TYPE icecore_control_stopped gauge\nicecore_control_stopped {stopped}\n\
                 # TYPE icecore_control_terms_led_total counter\n\
                 icecore_control_terms_led_total {terms}\n\
                 # TYPE icecore_audit_pending gauge\nicecore_audit_pending {pending}\n\
                 # TYPE icecore_audit_records_total counter\nicecore_audit_records_total {audited}\n\
                 # TYPE icecore_audit_dropped_total counter\nicecore_audit_dropped_total {dropped}\n"
            ));
        }
        // requests for streams this node does not hold: each cost a hop to one that does
        let forwarded = self.forwarded.load(Ordering::Relaxed);
        out.push_str(&format!(
            "# TYPE icecore_forwarded_total counter\nicecore_forwarded_total {forwarded}\n"
        ));
    }

    fn peer_metrics(&self, out: &mut String) {
        use std::fmt::Write;
        out.push_str("# TYPE icecore_replicate_seconds histogram\n");
        for p in &self.members().peers {
            let peer = format!("peer=\"{}\"", p.cfg.id);
            p.replicate
                .render(out, "icecore_replicate_seconds", &peer, 1e9);
        }
        // (a batch whose replicates are in flight is not below target yet)
        let under: usize = (self.under.lock().values())
            .map(|m| m.values().filter(|e| e.3).count())
            .sum();
        let _ = writeln!(
            out,
            "# TYPE icecore_under_replicated_batches gauge\nicecore_under_replicated_batches {under}"
        );
        let contested = self.local.contested_count();
        let _ = writeln!(
            out,
            "# TYPE icecore_contested_batches gauge\nicecore_contested_batches {contested}"
        );
        let resent = self.resent.load(Ordering::Relaxed);
        let _ = writeln!(
            out,
            "# TYPE icecore_repair_resent_total counter\nicecore_repair_resent_total {resent}"
        );
        out.push_str("# TYPE icecore_repair_fetched_bytes_total counter\n");
        for p in &self.members().peers {
            let n = p.fetched_bytes.load(Ordering::Relaxed);
            let _ = writeln!(
                out,
                "icecore_repair_fetched_bytes_total{{peer=\"{}\"}} {n}",
                p.cfg.id
            );
        }
        out.push_str("# TYPE icecore_peer_up gauge\n");
        for p in &self.members().peers {
            let up = (p.link.lock().as_ref()).is_some_and(|c| !c.is_closed()) as u8;
            let _ = writeln!(out, "icecore_peer_up{{peer=\"{}\"}} {up}", p.cfg.id);
        }
    }

    fn oldest_deleted(&self) -> Option<u64> {
        self.archive.as_ref().and_then(|a| a.oldest_deleted())
    }
}

/// Whether a node passed an append answered that it cannot say the batch is stored (its disk
/// failed, or too few copies confirmed): the stream's next node may (`Node::forward`).
fn ack_unknown(f: &Frame) -> bool {
    parse_frame_ack(f).is_ok_and(|a| a.status == AckStatus::Unknown)
}

/// The cluster's tests of the node (`Node`), and of the local node through it.
#[cfg(test)]
// (helpers that only the Enterprise edition's tests use: idle in the Community build)
#[cfg_attr(not(feature = "enterprise"), allow(dead_code, unused_imports))]
// Limitation: its reads of the clock are test-only, so they read it directly as tests/ do;
// route them through `crate::clock` (as the src/ reads are) once a simulated clock drives them
#[allow(clippy::disallowed_methods)]
mod tests;

/// `Node::run` against SIGTERM's rule (icecore-node's `sigterm`): once the node serves, `stop`
/// drains it (`Node::drain`) and `run` says so, true, where a storage fault says false
/// (`tests`, `a_node_run_returns_once_its_storage_faults`).
#[cfg(test)]
mod model_drain {
    use super::*;

    /// Why: SIGTERM ended the node at once, its requests in flight cut.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_told_to_stop_drains_and_its_run_says_so() {
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.target_copies = 1;
        let (held, at) = icecore_node::test_util::reserve();
        c.listen_tcp = Some(at);
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let run = tokio::spawn(Node::run(c, |_| async {
            let _ = stopped.await;
        }));
        // (until it listens or its run ends: a start under a loaded runner took over the 10 s
        // this gave it once, test-community on an earlier change; the cap is a backstop, not a budget)
        let listening = async {
            while tokio::net::TcpStream::connect(at).await.is_err() && !run.is_finished() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let waited = tokio::time::timeout(Duration::from_secs(120), listening).await;
        assert!(
            waited.is_ok() && !run.is_finished(),
            "the node never listened"
        );
        drop(held);
        stop.send(()).unwrap();
        let ran = tokio::time::timeout(Duration::from_secs(10), run).await;
        let ran = ran.expect("run returns once drained").unwrap();
        assert!(matches!(ran, Ok(true)), "{ran:?}");
        assert!(
            tokio::net::TcpStream::connect(at).await.is_err(),
            "it listens on"
        );
    }
}
