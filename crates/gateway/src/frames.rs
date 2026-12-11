//! The gateway: the one door a tenant reaches (the design notes, D2; stage 4).
//!
//! It speaks the nodes' own frames (`rpc`, `proto`), which `results/protocol.md` measured as
//! the fastest of eight candidates, so the SDK (`icecore-client`) works through it unchanged. It
//! holds no stream and no state a restart loses: a tenant's request is checked against the
//! tenant's token, then sent as it is to a node under the gateway's own token, and the node's
//! answer goes back as it came. What it adds is the checking:
//!
//! - **Who.** A connection's hello names a tenant by its token (`Config::tokens`), or
//!   by a key the control plane issued (`control`, `Keys`): the gateway asks a node what the
//!   key opens, goes by the answer for `KEY_TTL`, and asks again at the next request after
//!   that, so a key revoked while its connection is open stops here too. The nodes' token is
//!   not a tenant's, and a tenant's token is no node's.
//! - **What.** One rule, the node's (`node::need`, `TokenConfig::allows`): a request about a
//!   stream under one of the tenant's prefixes, to read or write as the token may. A request
//!   that is not about one stream (status, repair, placement, a feed of every stream) and a
//!   replicate are refused: no tenant's token has them. So is an owner's (`Promise`, `Own`, and
//!   `FetchLog` of an owner log): it counts a majority of the stream's nodes, and this door is
//!   one to them all.
//! - **How much.** A tenant's `append_bytes_per_s` is one rate for the cluster, counted by one
//!   node however many gateways it comes through (`Keys::admit`, `Node::admit_rate`); the
//!   requests in flight are held to `inflight_bytes`, a connection's answers to
//!   `CONN_OUT_BYTES` and its feeds to `MAX_FEEDS_PER_CONN`, as on a node; the gateway's
//!   connections to `max_conns` and a tenant's feeds over all of its to `tenant_feeds`. Room for an
//!   answer is taken from the connection before a node is asked for it (`answer_bound`), so
//!   a tenant that does not read its socket has no answer fetched that it has no room for.
//!   A feed is not held that way: each holds the frames its own connection to its node has
//!   read ahead (`MeshClient::feed`: four, and the one waiting for room), outside the
//!   connection's meter (`Limitation:` at `feed`).
//!
//! An append keeps its bytes, so its identity and the nodes' rule for retries hold through
//! the gateway: an append the gateway could not get acknowledged is answered `Unknown`, the
//! SDK sends the same bytes again, here or through another gateway, and the nodes store them
//! once.
use crate::Config;
use crate::admit::{Admit, Held, Refused, Use};
use anyhow::{Context, Result, bail};
use bytes::{Bytes, BytesMut};
use icecore_node::keys::parse_key;
use icecore_node::node::{
    CONN_OUT_BYTES, MAX_FEEDS_PER_CONN, MAX_HELLO_BYTES, Need, TokenConfig, answer_bound,
    constant_time_eq, names_its_writers, need,
};
use icecore_wire::client::MeshClient;
use icecore_wire::proto::*;
use icecore_wire::rpc::{
    BoxRead, BoxWrite, Meter, Out, RpcClient, read_frame_admitted, read_frame_max,
    write_loop_metered,
};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc};

/// Connections the frames door serves at once, unless its config says (`Config::max_conns`):
/// as the HTTP door.
pub const MAX_CONNS: usize = 16_384;
/// Live feeds a tenant's token has open at once, unless the config says
/// (`Config::tenant_feeds`): four connections' worth (`MAX_FEEDS_PER_CONN` each). A feed dials
/// a node, so without it a tenant's connections times their feeds are that many sockets on the
/// nodes.
pub const TENANT_FEEDS: usize = 4 * MAX_FEEDS_PER_CONN;

/// What a tenant's requests did, since the gateway started.
#[derive(Default)]
pub struct Counts {
    pub appends: AtomicU64,
    pub append_bytes: AtomicU64,
    pub requests: AtomicU64,
    pub refused: AtomicU64,
    pub over_rate: AtomicU64,
}

/// An event's logical bytes, as a reader gets it back: one of the codec's (a chunk tag, whole
/// or first, then what `icecore_wire::extents::check` takes at its sequence) is its rebuilt length,
/// as the HTTP door counts an encoded event; any other is its payload. (A rebuilt event holds
/// what readers see of the bytes a log adds: a literal no event copies is in none.)
pub fn logical_bytes(e: &Event) -> u64 {
    let tagged = e
        .payload
        .split_first()
        .filter(|(tag, _)| **tag <= icecore_wire::chunks::FIRST);
    let rebuilt = tagged.and_then(|(_, rest)| icecore_wire::extents::check(rest, e.seq).ok());
    rebuilt.unwrap_or(e.payload.len()) as u64
}

/// The events of a batch and their logical bytes (none for one that does not parse).
fn logical(batch: Bytes) -> (u64, u64) {
    let Ok(b) = Batch::parse(batch) else {
        return (0, 0);
    };
    b.events()
        .fold((0, 0), |(n, bytes), e| (n + 1, bytes + logical_bytes(&e)))
}

/// The logical bytes of an answer of batches (`Kind::Batches`: repeated `u32 len | batch`).
fn logical_of_batches(body: &Bytes) -> u64 {
    let (mut at, mut bytes) = (0, 0);
    while let Some(len) = body.get(at..at + 4) {
        let len = u32::from_le_bytes(len.try_into().expect("four bytes")) as usize;
        let Some(batch) = body.get(at + 4..at + 4 + len) else {
            break;
        };
        bytes += logical(body.slice_ref(batch)).1;
        at += 4 + len;
    }
    bytes
}

/// The logical bytes of the events of a snapshot read's answer (`ControlResp::Read`; none of
/// any other answer).
fn logical_of_read(body: &[u8]) -> u64 {
    let Ok(ControlResp::Read { events, .. }) = serde_json::from_slice(body) else {
        return 0;
    };
    events.iter().map(logical_bytes).sum()
}

struct Tenant {
    cfg: TokenConfig,
    counts: Arc<Counts>,
    /// Its rate, quotas and ledger (`Admit::held`).
    held: Arc<dyn Held>,
    /// `Config::tenant_feeds`: a token's own, or the one of a key's tenant.
    feeds: Arc<Semaphore>,
}

impl Tenant {
    /// Adds `n` to what the tenant used (`Held::meter`).
    fn meter(&self, what: Use, n: u64) {
        self.held.meter(what, n);
    }

    /// Adds what `n` works out, if the tenancy counts it (`Held::meters`: a Community
    /// gateway's does not, and no batch is parsed for it).
    fn meter_with(&self, what: Use, n: impl FnOnce() -> u64) {
        if self.held.meters() {
            self.held.meter(what, n());
        }
    }
}

/// How long a gateway goes by what a node said of a key before it asks again. A revoked key
/// therefore stops at a gateway within the nodes' lease (`control::LEASE_MS`, after which no
/// node says it is good) plus this.
pub const KEY_TTL: Duration = Duration::from_secs(1);

/// What the two doors of one gateway hold together (`icecore_gateway::open`): the nodes'
/// client, the gateway's tenancy (`Admit`), and the config's tokens, checked, each with its
/// own tenancy. A tenant through both doors has one rate and one ledger, whichever doors
/// listen, and a key is asked about once. Each door holds
/// its own bytes of requests: the HTTP door holds a body's room up to its body timeout, and
/// this door's frames, which wait for room with no time limit, must not wait behind it.
#[derive(Clone)]
pub struct Shared {
    pub client: icecore_client::Client,
    pub admit: Arc<dyn Admit>,
    pub tenants: Vec<(TokenConfig, Arc<dyn Held>)>,
}

impl Shared {
    /// The nodes of `cfg` as its `node_token`, and its tokens (`new`), with the tenancy
    /// `admit` makes of the nodes' client.
    pub fn open(
        cfg: &Config,
        admit: impl FnOnce(&icecore_client::Client) -> Arc<dyn Admit>,
    ) -> Result<Shared> {
        let timeout = Duration::from_millis(cfg.rpc_timeout_ms);
        let mut client =
            icecore_client::Client::connect_with_timeout(&cfg.nodes, &cfg.node_token, timeout)
                .context("nodes")?;
        client.set_append_deadline(Duration::from_millis(cfg.append_deadline_ms))?;
        let admit = admit(&client);
        admit.check(cfg)?;
        Shared::new(client, &cfg.node_token, &cfg.tokens, admit)
    }

    /// The tenants' `tokens`, each with its tenancy (`Admit::held`: its limiter). Tokens that
    /// would not confine a tenant are refused, as a node refuses them: an empty token or
    /// prefix, a token given twice, a tenant's token that is the nodes'.
    pub fn new(
        client: icecore_client::Client,
        node_token: &str,
        tokens: &[TokenConfig],
        admit: Arc<dyn Admit>,
    ) -> Result<Shared> {
        anyhow::ensure!(!node_token.is_empty(), "the nodes' token is empty");
        for (i, t) in tokens.iter().enumerate() {
            anyhow::ensure!(!t.token.is_empty(), "a tenant's token is empty");
            anyhow::ensure!(
                t.token != node_token,
                "a tenant's token is the nodes' token"
            );
            anyhow::ensure!(
                tokens[..i].iter().all(|o| o.token != t.token),
                "a tenant's token is given twice"
            );
            anyhow::ensure!(
                !t.prefixes.is_empty() && t.prefixes.iter().all(|p| !p.is_empty()),
                "a tenant's token needs prefixes, none of them empty"
            );
            anyhow::ensure!(
                !t.prefixes
                    .iter()
                    .any(|p| icecore_node::keys::reaches_ledger(p)),
                "a tenant's prefix reaches the usage ledgers ({})",
                icecore_node::keys::LEDGER
            );
            anyhow::ensure!(
                t.append_bytes_per_s != Some(0),
                "a tenant's rate is 0: leave it out for no limit"
            );
        }
        let held = |t: &TokenConfig| {
            let rate = (t.append_bytes_per_s).map(|r| (icecore_node::node::rate_key(&t.token), r));
            admit.held(&t.prefixes[0], rate)
        };
        Ok(Shared {
            tenants: tokens.iter().map(|t| (t.clone(), held(t))).collect(),
            admit,
            client,
        })
    }
}

/// Who a connection is: the holder of `Config::tokens[i]`, or of a key, which is
/// asked about again at every request.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Who {
    Token(usize),
    Key(Arc<str>),
}

/// What lasts of a tenant that comes with keys: its counts, and its `Tenant::feeds`.
type KeyHeld = (Arc<Counts>, Arc<Semaphore>);

pub struct Gateway {
    cfg: Config,
    tenants: Vec<Arc<Tenant>>,
    admit: Arc<dyn Admit>,
    /// The counts of the tenants that came with a key, by prefix, and each one's feeds.
    key_counts: parking_lot::Mutex<HashMap<String, KeyHeld>>,
    mc: Arc<MeshClient>,
    /// The nodes' SDK, for what a tenant asks of the stream's nodes together (`Latest`).
    client: icecore_client::Client,
    admitted: Meter,
    /// `Config::max_conns`.
    conns: Arc<Semaphore>,
}

/// Room taken from a connection's `CONN_OUT_BYTES` for an answer (`Out::room`).
type Room = Option<tokio::sync::OwnedSemaphorePermit>;

/// The node a request for `stream` is sent to first: every gateway picks the same one, so a
/// stream's appends meet one node's dedup index, as the SDK's own producers do. (A node that
/// does not hold the stream passes the request to one that does.)
pub fn preferred(stream: &str, nodes: usize) -> usize {
    (xxhash_rust::xxh3::xxh3_64(stream.as_bytes()) % nodes as u64) as usize
}

/// The next connection: a failed accept (out of descriptors, a connection reset before it
/// was taken) is tried again, after a pause (`retried`).
pub async fn accepted(l: &tokio::net::TcpListener) -> tokio::net::TcpStream {
    retried(|| l.accept()).await.0
}

#[cfg(test)]
use icecore_node::node::ACCEPT_PAUSE;
use icecore_node::node::retried;

/// The stream a control request is about, if it is about one.
fn stream_of(c: &Control) -> Option<&str> {
    match need(c) {
        Need::Read(s) | Need::Write(s) | Need::Reach(s) | Need::List(s) => Some(s),
        Need::All => None,
    }
}

impl Gateway {
    /// A gateway for `cfg` (`Shared::open` checks its tokens), with this crate's tenancy
    /// (`DEFAULT_ADMIT`).
    pub fn open(cfg: Config) -> Result<Arc<Gateway>> {
        let shared = Shared::open(&cfg, crate::DEFAULT_ADMIT)?;
        Ok(Gateway::open_with(cfg, shared))
    }

    /// `open`, held with the HTTP door to what they `share`: its tenants, rates and ledgers.
    pub fn open_with(cfg: Config, share: Shared) -> Arc<Gateway> {
        let tenant = |(t, held): &(TokenConfig, Arc<dyn Held>)| Tenant {
            cfg: t.clone(),
            counts: Arc::default(),
            held: held.clone(),
            feeds: Arc::new(Semaphore::new(cfg.tenant_feeds.max(1))),
        };
        let tenants = share.tenants.iter().map(tenant).map(Arc::new).collect();
        Arc::new(Gateway {
            admitted: Meter::new(cfg.inflight_bytes),
            conns: Arc::new(Semaphore::new(cfg.max_conns.max(1))),
            tenants,
            admit: share.admit,
            key_counts: Default::default(),
            mc: share.client.mesh().clone(),
            client: share.client,
            cfg,
        })
    }

    /// A tenant's counts, by its prefixes (the token is a secret).
    pub fn counts(&self, prefix: &str) -> Option<Arc<Counts>> {
        let t = (self.tenants.iter()).find(|t| t.cfg.prefixes.iter().any(|p| p == prefix));
        let of_key = || Some(self.key_counts.lock().get(prefix)?.0.clone());
        t.map(|t| t.counts.clone()).or_else(of_key)
    }

    /// Listens for tenants at `at`, and returns where (`at` may ask for port 0).
    pub async fn spawn_listener(self: &Arc<Self>, at: SocketAddr) -> Result<SocketAddr> {
        Ok(self.listen(self.bind(at).await?))
    }

    /// The socket at `at` and the TLS of the door, no task spawned: an error later in startup
    /// drops the socket with it (`crate::open_with`).
    pub(crate) async fn bind(&self, at: SocketAddr) -> Result<crate::Bound> {
        let l = (tokio::net::TcpListener::bind(at).await).with_context(|| format!("bind {at}"))?;
        let tls = match &self.cfg.tls {
            Some(t) => Some(icecore_wire::transport::acceptor(&t.cert, &t.key)?),
            None => None,
        };
        Ok(crate::Bound {
            at: l.local_addr()?,
            l,
            tls,
        })
    }

    /// Listens for tenants on what `bind` bound, and says where.
    pub(crate) fn listen(self: &Arc<Self>, b: crate::Bound) -> SocketAddr {
        let crate::Bound { l, at, tls } = b;
        tracing::info!("gateway listening on {at}");
        let gw = self.clone();
        tokio::spawn(async move {
            // (past the limit a connection waits to be accepted, and holds nothing here)
            while let Ok(place) = gw.conns.clone().acquire_owned().await {
                let s = accepted(&l).await;
                let _ = s.set_nodelay(true);
                let (gw, tls) = (gw.clone(), tls.clone());
                tokio::spawn(async move {
                    let _place = place;
                    let Some(tls) = tls else {
                        let (r, w) = s.into_split();
                        return gw.serve_conn(Box::new(r), Box::new(w)).await;
                    };
                    // (as a node: a client that never finishes its handshake does not keep
                    // the task)
                    let hello = tokio::time::timeout(Duration::from_secs(5), tls.accept(s));
                    if let Ok(Ok(s)) = hello.await {
                        let (r, w) = tokio::io::split(s);
                        gw.serve_conn(Box::new(r), Box::new(w)).await
                    }
                });
            }
        });
        at
    }

    /// Who a hello's token names. Every tenant's token is compared, each without stopping
    /// at the first byte that differs, so a miss takes as long as a hit. A token that is
    /// none of them and is shaped as a key is a key's holder, if the nodes say so
    /// (`tenant`). A hello that claims to be a node is no tenant's.
    fn authenticate(&self, body: &[u8]) -> Result<Who> {
        let h: Hello = serde_json::from_slice(body)?;
        anyhow::ensure!(h.node_id.is_none(), "a node does not connect to a gateway");
        let mut found = None;
        for (i, t) in self.tenants.iter().enumerate() {
            if constant_time_eq(h.token.as_bytes(), t.cfg.token.as_bytes()) {
                found = Some(Who::Token(i));
            }
        }
        let key = || parse_key(&h.token).map(|_| Who::Key(h.token.as_str().into()));
        found.or_else(key).context("bad token")
    }

    /// The tenant a connection is now. Ok(None): its key is not taken (any more). Err: no
    /// node could say, and nothing is allowed on a guess.
    async fn tenant(&self, who: &Who) -> Result<Option<Arc<Tenant>>> {
        let token = match who {
            Who::Token(i) => return Ok(Some(self.tenants[*i].clone())),
            Who::Key(token) => token,
        };
        let Some((cfg, held)) = self.admit.key(token).await? else {
            return Ok(None);
        };
        let new = || {
            let feeds = Semaphore::new(self.cfg.tenant_feeds.max(1));
            (Arc::default(), Arc::new(feeds))
        };
        let mut places = self.key_counts.lock();
        let place = places.entry(cfg.prefixes[0].clone()).or_insert_with(new);
        let (counts, feeds) = place.clone();
        Ok(Some(Arc::new(Tenant {
            cfg,
            counts,
            held,
            feeds,
        })))
    }

    /// The tenant, for a request that is answered with an error when there is none.
    async fn taken(&self, who: &Who) -> Result<Arc<Tenant>> {
        self.tenant(who)
            .await?
            .context("forbidden: the key is not taken")
    }

    async fn serve_conn(self: Arc<Self>, mut r: BoxRead, w: BoxWrite) {
        let mut buf = BytesMut::new();
        let first = read_frame_max(&mut r, &mut buf, MAX_HELLO_BYTES);
        // a first frame that is no hello, none within 5 s, or a token that is no tenant's:
        // the connection ends with no answer
        let hello = tokio::time::timeout(Duration::from_secs(5), first).await;
        let hello = hello.ok().and_then(|f| f.ok().flatten());
        let hello = hello.filter(|f| f.kind == Kind::Hello);
        let known = |f: Frame| Some((self.authenticate(&f.body).ok()?, f));
        let Some((who, hello)) = hello.and_then(known) else {
            return;
        };
        let (tx, rx) = mpsc::channel::<Frame>(4096);
        let meter = Meter::new(CONN_OUT_BYTES);
        let tx = Out::metered(tx, meter.clone());
        tokio::spawn(async move {
            let _ = write_loop_metered(w, rx, Some(meter)).await;
        });
        // a key no node takes is a bad token; one that no node could be asked about is told
        // so, and may come again
        let first = match self.tenant(&who).await {
            // (the protocol the door speaks to a tenant's SDK: it takes `AppendMany`)
            Ok(Some(_)) => Frame::new(
                Kind::Ack,
                hello.req_id,
                PEER_PROTOCOL.to_le_bytes().to_vec().into(),
            ),
            Ok(None) => return,
            Err(e) => Frame::new(Kind::Error, hello.req_id, Bytes::from(format!("{e:#}"))),
        };
        let greeted = first.kind == Kind::Ack;
        let _ = tx.send(first, &mut None).await;
        if !greeted {
            return;
        }
        let per_conn = Arc::new(Semaphore::new(4096));
        let feeds = Arc::new(Semaphore::new(MAX_FEEDS_PER_CONN));
        // a feed ends with its connection: its task is stopped when this returns, and the
        // feed's own connection to its node closes with it
        let mut feeding = tokio::task::JoinSet::new();
        // the open feeds of several streams, by req_id: a frame on one is a change of it
        let mut many: HashMap<u64, mpsc::Sender<Frame>> = HashMap::new();
        loop {
            // (room for a frame's bytes before they are read: its sender waits for it, and the
            // next frame is not read until then)
            let (f, room) = match read_frame_admitted(&mut r, &mut buf, &self.admitted).await {
                Ok(Some(f)) => f,
                _ => break,
            };
            // (a feed's request is parsed and let go: its room with it)
            let room = room.filter(|_| !matches!(f.kind, Kind::Subscribe | Kind::SubscribeMany));
            if f.kind == Kind::SubscribeMany
                && let Some(c) = many.get(&f.req_id).filter(|c| !c.is_closed())
            {
                // (its reader waits for room: the next frame is not read until then)
                let _ = c.send(f).await;
                continue;
            }
            if matches!(f.kind, Kind::Subscribe | Kind::SubscribeMany) {
                let (gw, tx, id, who) = (self.clone(), tx.clone(), f.req_id, who.clone());
                match feeds.clone().try_acquire_owned() {
                    Ok(permit) => {
                        many.retain(|_, c| !c.is_closed());
                        let (to, changes) = mpsc::channel(4);
                        if f.kind == Kind::SubscribeMany {
                            many.insert(id, to);
                        }
                        while feeding.try_join_next().is_some() {}
                        feeding.spawn(async move {
                            let fed = match f.kind {
                                Kind::Subscribe => gw.feed(f, &who, &tx).await,
                                _ => gw.feed_many(f, &who, &tx, changes).await,
                            };
                            if let Err(e) = fed {
                                let e = Frame::new(Kind::Error, id, Bytes::from(e.to_string()));
                                let _ = tx.send(e, &mut None).await;
                            }
                            drop(permit);
                        });
                    }
                    Err(_) => {
                        let e =
                            format!("more than {MAX_FEEDS_PER_CONN} live feeds on a connection");
                        let e = Frame::new(Kind::Error, id, Bytes::from(e));
                        let _ = tx.send(e, &mut None).await;
                    }
                }
                continue;
            }
            let permit = per_conn.clone().acquire_owned().await;
            let permit = permit.expect("the semaphore is never closed");
            let (gw, tx, who) = (self.clone(), tx.clone(), who.clone());
            tokio::spawn(async move {
                let id = f.req_id;
                let (resp, mut out) = match gw.answer(f, &who, &tx).await {
                    Ok(r) => r,
                    Err(e) => (
                        Frame::new(Kind::Error, id, Bytes::from(e.to_string())),
                        None,
                    ),
                };
                drop(room);
                let _ = tx.send(resp, &mut out).await;
                drop(permit);
            });
        }
    }

    /// Whether the tenant's token reaches what the request needs; a refusal is counted.
    fn allow(&self, t: &Tenant, need: Need<'_>) -> Result<()> {
        if !t.cfg.allows(need) {
            t.counts.refused.fetch_add(1, Ordering::Relaxed);
            bail!("forbidden: {need:?}");
        }
        Ok(())
    }

    /// One request of a tenant: checked, sent to a node, and the node's answer, with the
    /// room it was fetched into: taken from the tenant's connection before a node is asked
    /// (`answer_bound`, as a node takes it before it builds an answer).
    async fn answer(&self, f: Frame, who: &Who, tx: &Out) -> Result<(Frame, Room)> {
        let id = f.req_id;
        if f.kind == Kind::Append {
            let ack = Frame::new(Kind::Ack, id, self.append(f.body, who).await);
            return Ok((ack, None));
        }
        // each append as an `Append` of it, every check its own, one ack each in order
        // (crates/models/src/append_many.rs). Limitation: each goes on to a node alone; a frame
        // to each node too, if the door's appends to its nodes show in their CPU
        if f.kind == Kind::AppendMany {
            let acks = decode_append_many(f.body)?
                .into_iter()
                .map(|a| self.append(a, who));
            let acks = futures_util::future::join_all(acks).await.concat();
            return Ok((Frame::new(Kind::Ack, id, acks.into()), None));
        }
        let t = self.taken(who).await?;
        match f.kind {
            Kind::Control => {
                let c: Control = serde_json::from_slice(&f.body)?;
                t.counts.requests.fetch_add(1, Ordering::Relaxed);
                t.meter(Use::Requests, 1);
                self.allow(&t, need(&c))?;
                // what only a node asks a node
                if matches!(
                    c,
                    Control::Streams { local: true, .. } | Control::Stored { .. }
                ) {
                    t.counts.refused.fetch_add(1, Ordering::Relaxed);
                    bail!("forbidden: a node's own answer");
                }
                // an owner counts a majority of the stream's nodes (crates/models/src/owned.rs,
                // `majority_tail`), and this door is one to them all: it would count one node's
                // promise as a majority's. An owner log by its sequence is an owner's read, past
                // what readers read (`node::need`)
                let owner_log = matches!(&c, Control::FetchLog { log, .. } if log.writer == OWNER);
                if owner_log
                    || matches!(
                        c,
                        Control::Promise { .. } | Control::Own { .. } | Control::DeleteOwned { .. }
                    )
                {
                    t.counts.refused.fetch_add(1, Ordering::Relaxed);
                    bail!("forbidden: an owned stream, through the gateway");
                }
                // the tenant's SDK asks where a stream is so as to send to its nodes itself:
                // to a tenant every stream is here (an empty address: the one it asked)
                // (and its nodes' dedup window, which its consumers keep the ids they delivered
                // for: an earlier change; one that cannot be asked says none)
                if let Control::Nodes { stream } = &c {
                    let here = Member {
                        id: 0,
                        domain: String::new(),
                        addr: String::new(),
                    };
                    let first = preferred(stream, self.mc.node_count());
                    let body = Bytes::from(serde_json::to_vec(&c)?);
                    let asked = self.forward(first, Kind::Control, body, id).await;
                    let dedup = match asked.and_then(RpcClient::answer) {
                        Ok(f) => match serde_json::from_slice(&f.body) {
                            Ok(ControlResp::Nodes { dedup, .. }) => dedup,
                            _ => None,
                        },
                        Err(_) => None,
                    };
                    let nodes = ControlResp::Nodes {
                        nodes: vec![here],
                        dedup,
                    };
                    let body = Bytes::from(serde_json::to_vec(&nodes)?);
                    return Ok((Frame::new(Kind::ControlResp, id, body), None));
                }
                // (a request a tenant may send is about a stream, or a prefix of streams)
                let about = stream_of(&c).context("forbidden: not about a stream")?;
                let first = preferred(about, self.mc.node_count());
                // a tenant's position names only writer logs its stream has, as a node holds a
                // scoped token's to: sent under the nodes' token, a node would take any
                //
                if let Control::Commit { stream, cursor, .. } = &c {
                    let end = Control::CursorAt {
                        stream: stream.clone(),
                        time_ms: u64::MAX,
                    };
                    let body = Bytes::from(serde_json::to_vec(&end)?);
                    let f = self.forward(first, Kind::Control, body, id).await?;
                    let f = RpcClient::answer(f)?;
                    let end: ControlResp = serde_json::from_slice(&f.body)?;
                    let has = (end.cursor().unwrap_or_default().into_iter())
                        .map(|(w, e, _)| (w, e))
                        .collect();
                    if let Err(e) = names_its_writers(stream, cursor, &has) {
                        t.counts.refused.fetch_add(1, Ordering::Relaxed);
                        return Err(e);
                    }
                    // (a commit is a record on every node of the stream: admitted as a claim,
                    // as the HTTP door admits it)
                    let admitted = t.held.admit(stream, crate::http::CLAIM_BYTES).await;
                    if let Err(r) = admitted {
                        t.counts.refused.fetch_add(1, Ordering::Relaxed);
                        match r {
                            Refused::Quota(why) => bail!("{why}"),
                            Refused::Rate => bail!("over the append rate: try again"),
                        }
                    }
                }
                let room = tx.room(answer_bound(&c)).await;
                let answer = match c {
                    // the tenant asks one node, this door: the newest values of as many of the
                    // stream's nodes as meet every two that acknowledged a put
                    // (crates/models/src/latest.rs; one node's answer missed one)
                    Control::Latest { ref stream } => {
                        let (entries, order, floor) = self.client.latest_ordered(stream).await?;
                        let r = ControlResp::Latest {
                            entries,
                            order,
                            floor,
                        };
                        Frame::new(Kind::ControlResp, id, serde_json::to_vec(&r)?.into())
                    }
                    // (and its group's position, of as many nodes as meet every two copies of a
                    // commit: the Resume model in crates/models/src/consumers.rs)
                    Control::Position {
                        ref group,
                        ref stream,
                    } => {
                        let (cursor, order, generation) =
                            self.client.position(group, stream).await?;
                        let r = ControlResp::Cursor {
                            cursor,
                            order,
                            generation,
                        };
                        Frame::new(Kind::ControlResp, id, serde_json::to_vec(&r)?.into())
                    }
                    // applied again, a delete forgets a writer that started in between: sent
                    // to one node at most
                    Control::Delete { .. } => {
                        let (_, mut a) = self.mc.once(first, Kind::Control, f.body).await?;
                        a.req_id = id;
                        a
                    }
                    _ => self.forward(first, Kind::Control, f.body, id).await?,
                };
                // what a reader got: the events of the batches, as it rebuilds them (an event
                // it asks for whole, `ReadEvent`, it read in a batch already)
                // (a refusal's body is no batch, and counts nothing)
                t.meter_with(Use::ReadBytes, || match &c {
                    // (a read that asked for times: its batches after them)
                    Control::ReadCursor { .. } if answer.kind == Kind::TimedBatches => {
                        decode_timed_batches(answer.body.clone())
                            .map_or(0, |(_, b)| logical_of_batches(&b))
                    }
                    Control::ReadCursor { .. }
                    | Control::Fetch { .. }
                    | Control::FetchLog { .. } => logical_of_batches(&answer.body),
                    Control::Read { .. } => logical_of_read(&answer.body),
                    _ => 0,
                });
                Ok((answer, room))
            }
            // a hello again, a replicate, anything a node says to a node
            k => {
                t.counts.refused.fetch_add(1, Ordering::Relaxed);
                bail!("forbidden: {k:?}")
            }
        }
    }

    /// Sends a request to node `first`, then to each other node in turn until one answers,
    /// and gives its answer the tenant's request id. A node's refusal is an answer; a node
    /// that cannot be reached is not. (A request that reached a node and whose answer was
    /// lost is sent again: the requests a tenant may send are safe to repeat, but for a
    /// delete, which goes through `MeshClient::once`.)
    async fn forward(&self, first: usize, kind: Kind, body: Bytes, id: u64) -> Result<Frame> {
        let n = self.mc.node_count();
        let mut last = None;
        for i in 0..n {
            match self.mc.raw((first + i) % n, kind, body.clone()).await {
                Ok(mut f) => {
                    f.req_id = id;
                    return Ok(f);
                }
                Err(e) => last = Some(e),
            }
        }
        Err(last.expect("at least one node").context("no node answered"))
    }

    /// An append: the ack the tenant gets. Refused before any side effect when the token
    /// does not write the batch's stream or its key is not taken (`Rejected`: the SDK does
    /// not retry it), or the tenant is over its rate past what an append may wait or no node
    /// could say whether its key is good (`Unknown`: it does).
    async fn append(&self, body: Bytes, who: &Who) -> Bytes {
        let ack = |status, crc| {
            Ack {
                status,
                copies: 0,
                nodes: 0,
                crc,
            }
            .encode()
        };
        let batch = decode_append(body.clone()).ok().map(|(_, batch)| batch);
        let crc = ack_crc(batch.as_ref().map_or(0, batch_ident));
        let t = match self.tenant(who).await {
            Ok(Some(t)) => t,
            Ok(None) => return ack(AckStatus::Rejected, crc),
            Err(_) => return ack(AckStatus::Unknown, crc),
        };
        t.meter(Use::Requests, 1);
        let Some(batch) = batch else {
            t.counts.refused.fetch_add(1, Ordering::Relaxed);
            return ack(AckStatus::Rejected, 0);
        };
        let stream = Batch::stream_of(&batch).and_then(|s| std::str::from_utf8(s).ok());
        let Some(stream) = stream.filter(|s| self.allow(&t, Need::Write(s)).is_ok()) else {
            return ack(AckStatus::Rejected, crc);
        };
        // a tenant at its quota stores no more and starts no stream (and reads and deletes
        // as before); one over its rate waits its turn, or is told the outcome is unknown
        match t.held.admit(stream, batch.len() as u64).await {
            Ok(()) => {}
            Err(Refused::Quota(_)) => {
                t.counts.refused.fetch_add(1, Ordering::Relaxed);
                return ack(AckStatus::Rejected, crc);
            }
            Err(Refused::Rate) => {
                t.counts.over_rate.fetch_add(1, Ordering::Relaxed);
                return ack(AckStatus::Unknown, crc);
            }
        }
        // the node's ack as it is: it names the copies and the nodes that hold them. A node
        // that cannot say the batch is stored (`Unknown`), or cannot be reached: the next.
        let n = self.mc.node_count();
        let first = preferred(stream, n);
        let mut last = ack(AckStatus::Unknown, crc);
        for i in 0..n {
            let f = self.mc.raw((first + i) % n, Kind::Append, body.clone());
            let Ok(a) = f.await.and_then(|f| icecore_node::node::parse_frame_ack(&f)) else {
                continue;
            };
            last = a.encode();
            if a.status != AckStatus::Unknown {
                if a.is_success() {
                    t.counts.appends.fetch_add(1, Ordering::Relaxed);
                    (t.counts.append_bytes).fetch_add(batch.len() as u64, Ordering::Relaxed);
                    if t.held.meters() {
                        let (events, bytes) = logical(batch.clone());
                        t.meter(Use::AppendedEvents, events);
                        t.meter(Use::AppendedBytes, bytes);
                        t.meter(Use::AppendedWireBytes, batch.len() as u64);
                    }
                }
                break;
            }
        }
        last
    }

    /// A live feed of one of the tenant's streams: the feed of a node, frame for frame, over
    /// a connection of its own, which ends the node's feed when the tenant's ends (a feed
    /// ends with its connection). Limitation: a connection to a node per feed; a frame that
    /// ends one feed, and feeds sharing a connection, when tenants park many tails.
    /// Limitation: a feed whose tenant does not read holds up to five of its node's frames
    /// (the four its connection read ahead and the one waiting for the meter), which the
    /// connection's `CONN_OUT_BYTES` does not count. Room cannot be taken before the frame
    /// is awaited: an idle feed would hold it, and seven idle feeds would starve a
    /// connection's eighth. A feed that pulls from its node only when it holds room (a
    /// credit frame, or a socket it waits on to be readable) when parked tails of large
    /// batches show in a gateway's memory.
    async fn feed(&self, f: Frame, who: &Who, tx: &Out) -> Result<()> {
        let sub = Subscribe::decode(&f.body)?;
        let t = self.taken(who).await?;
        self.allow(&t, Need::Read(&sub.stream))?;
        t.meter(Use::Requests, 1);
        // a place among the tenant's feeds (the connection's is its caller's)
        let place = t.feeds.clone().try_acquire_owned();
        let _place = place.ok().with_context(|| {
            format!(
                "more than {} live feeds of a tenant's",
                self.cfg.tenant_feeds
            )
        })?;
        // (a feed is one request that lasts: its key is asked about as often as a request's)
        let mut again = tokio::time::interval(KEY_TTL);
        let stream = sub.stream.as_str();
        // (as this version writes it, which a node of the protocol before takes too)
        let body = Bytes::from(serde_json::to_vec(&sub)?);
        let n = self.mc.node_count();
        let first = preferred(stream, n);
        let mut last = anyhow::anyhow!("no nodes");
        for i in 0..n {
            let opened = self.mc.feed((first + i) % n, body.clone()).await;
            let (_conn, mut rx) = match opened {
                Ok(x) => x,
                Err(e) => {
                    last = e;
                    continue;
                }
            };
            loop {
                tokio::select! {
                    got = rx.recv() => {
                        // (the node ended it: the tenant is told, and opens it again)
                        let Some(mut push) = got else { bail!("the feed's node ended it") };
                        push.req_id = f.req_id;
                        t.meter_with(Use::ReadBytes, || logical(push.body.clone()).1);
                        anyhow::ensure!(tx.send(push, &mut None).await, "the tenant went");
                    }
                    () = tx.closed() => return Ok(()),
                    _ = again.tick() => drop(self.taken(who).await?),
                }
            }
        }
        Err(last.context("no node took the feed"))
    }
}

impl Gateway {
    /// A tenant's feed of several streams: one of its places among its feeds, opened
    /// on a node, which carries the members it does not hold (`Node::relay_many`). The nodes
    /// see the gateway, so the tenant is kept to its prefixes here: a member outside them is
    /// refused with why in the gateway's own answer, and never reaches a node. What the node
    /// answers and pushes is passed on, its pushes metered as the tenant's reads, and the
    /// tenant's key is asked about as often as a request's.
    async fn feed_many(
        &self,
        first: Frame,
        who: &Who,
        tx: &Out,
        mut changes: mpsc::Receiver<Frame>,
    ) -> Result<()> {
        let t = self.taken(who).await?;
        t.meter(Use::Requests, 1);
        let place = t.feeds.clone().try_acquire_owned();
        let _place = place.ok().with_context(|| {
            format!(
                "more than {} live feeds of a tenant's",
                self.cfg.tenant_feeds
            )
        })?;
        let mut again = tokio::time::interval(KEY_TTL);
        // a change, its members outside the tenant's prefixes answered here
        let kept = async |f: &Frame| -> Result<SubscribeMany> {
            let mut c: SubscribeMany = serde_json::from_slice(&f.body)?;
            let mut done = FeedChanged::default();
            c.add.retain(|s| match self.allow(&t, Need::Read(s)) {
                Ok(()) => true,
                Err(e) => {
                    done.refused.push((s.clone(), e.to_string()));
                    false
                }
            });
            if done != FeedChanged::default() {
                let body = serde_json::to_vec(&done).expect("json");
                let f = Frame::new(Kind::ControlResp, f.req_id, body.into());
                anyhow::ensure!(tx.send(f, &mut None).await, "the tenant went");
            }
            Ok(c)
        };
        let c = kept(&first).await?;
        let n = self.mc.node_count();
        let at = c.add.first().map_or(0, |s| preferred(s, n));
        let mut last = anyhow::anyhow!("no nodes");
        for i in 0..n {
            let opened = self.mc.subscribe_many_raw((at + i) % n, &c).await;
            let (conn, id, mut rx) = match opened {
                Ok(x) => x,
                Err(e) => {
                    last = e;
                    continue;
                }
            };
            loop {
                tokio::select! {
                    got = rx.recv() => {
                        // (the node ended it: the tenant is told, and opens it again)
                        let Some(mut f) = got else { bail!("the feed's node ended it") };
                        f.req_id = first.req_id;
                        if f.kind == Kind::Push {
                            t.meter_with(Use::ReadBytes, || logical(f.body.clone()).1);
                        }
                        anyhow::ensure!(tx.send(f, &mut None).await, "the tenant went");
                    }
                    f = changes.recv() => {
                        // (its connection ended)
                        let Some(f) = f else { return Ok(()) };
                        let c = serde_json::to_vec(&kept(&f).await?).expect("json");
                        conn.again(Frame::new(Kind::SubscribeMany, id, c.into())).await?;
                    }
                    () = tx.closed() => return Ok(()),
                    _ = again.tick() => drop(self.taken(who).await?),
                }
            }
        }
        Err(last.context("no node took the feed"))
    }
}

/// The frames door of `cfg`, with a tenancy for tests (`admit::testing::Counted`).
#[cfg(test)]
fn open_gw(cfg: Config) -> Result<Arc<Gateway>> {
    let counted =
        |_: &icecore_client::Client| crate::admit::testing::Counted::new() as Arc<dyn Admit>;
    Ok(Gateway::open_with(
        cfg.clone(),
        Shared::open(&cfg, counted)?,
    ))
}

#[cfg(test)]
mod props {
    use super::*;
    use crate::admit::testing::Counted;
    use proptest::prelude::*;

    proptest::proptest! {
        /// Why: a tenant is billed the same for an event whichever door it came by, and the
        /// HTTP door counts an encoded event at its rebuilt length. Through this door the
        /// codec's events (a whole-event tag, then the recipe) count their rebuilt length;
        /// any other its payload; an answer of batches the sum of its batches' events, and
        /// one cut short only what it holds whole.
        #[test]
        fn an_event_counts_its_logical_bytes_whole_or_encoded(
            events in proptest::collection::vec(proptest::collection::vec(proptest::prelude::any::<u8>(), 1..300), 1..6),
            cut in 0usize..4000,
        ) {
            let log = LogId { stream: "s".into(), writer: "w".into(), epoch: 1 };
            let mut enc = icecore_wire::extents::Encoder::new(Default::default());
            let (mut coded, mut raw) = (vec![], vec![]);
            for (seq, ev) in events.iter().enumerate() {
                let recipe = enc.encode(seq as u64, ev).unwrap();
                coded.push([&[icecore_wire::chunks::WHOLE][..], &recipe].concat());
                // (a first byte that is no chunk tag: an event as it is)
                raw.push([&[9u8][..], ev].concat());
            }
            let batch = |evs: &[Vec<u8>]| {
                let evs: Vec<(u64, &[u8])> = evs.iter().map(|e| (0, &e[..])).collect();
                Batch::encode(&log, 0, &evs).unwrap()
            };
            let logical_sum: u64 = events.iter().map(|e| e.len() as u64).sum();
            let (coded, raw) = (batch(&coded), batch(&raw));
            proptest::prop_assert_eq!(logical(coded.clone()), (events.len() as u64, logical_sum));
            proptest::prop_assert_eq!(logical(raw.clone()).1, logical_sum + events.len() as u64);
            let mut body = BytesMut::new();
            for b in [&coded, &raw] {
                body.extend_from_slice(&(b.len() as u32).to_le_bytes());
                body.extend_from_slice(b);
            }
            let body = body.freeze();
            let whole = logical_of_batches(&body);
            proptest::prop_assert_eq!(whole, 2 * logical_sum + events.len() as u64);
            // cut short anywhere: the batches it holds whole, and nothing of a damaged one
            let short = body.slice(..cut.min(body.len()));
            let first = 4 + coded.len();
            let want = if short.len() == body.len() { whole } else if short.len() >= first { logical_sum } else { 0 };
            proptest::prop_assert_eq!(logical_of_batches(&short), want);
            proptest::prop_assert_eq!(logical(Bytes::from_static(b"not a batch")), (0, 0));
            // a snapshot read's events (text: what its answer carries as it is), and nothing
            // of another answer
            let text: Vec<Event> = (events.iter().enumerate())
                .map(|(seq, e)| Event {
                    stream: "s".into(),
                    writer: "w".into(),
                    epoch: 1,
                    seq: seq as u64,
                    event_time_us: 0,
                    payload: Bytes::from(vec![b'x'; e.len()]),
                })
                .collect();
            let read = ControlResp::Read { events: text, coverage: vec![] };
            let read = serde_json::to_vec(&read).unwrap();
            proptest::prop_assert_eq!(logical_of_read(&read), logical_sum);
            proptest::prop_assert_eq!(logical_of_read(b"{\"op\":\"committed\"}"), 0);
        }
    }

    /// Why: out of descriptors an accept fails at once, every time, until one is free. A
    /// listener that tried again without a pause took a core for as long as that lasted; it
    /// must wait between tries, and still take the connection once it can.
    #[tokio::test]
    async fn a_failed_accept_is_tried_again_after_a_pause() {
        let tries = std::cell::Cell::new(0u32);
        let t = crate::clock::now();
        let got = retried(|| {
            tries.set(tries.get() + 1);
            let r = match tries.get() {
                1..=3 => Err(std::io::Error::other("too many open files")),
                n => Ok(n),
            };
            async move { r }
        });
        assert_eq!(got.await, 4);
        let waited = crate::clock::elapsed(t);
        assert!(waited >= 3 * ACCEPT_PAUSE, "{waited:?}");
    }

    fn token(token: &str, prefixes: &[&str]) -> TokenConfig {
        TokenConfig {
            token: token.into(),
            prefixes: prefixes.iter().map(|p| p.to_string()).collect(),
            read: true,
            write: true,
            append_bytes_per_s: None,
        }
    }

    fn config(tokens: Vec<TokenConfig>) -> Config {
        let at = serde_json::json!({"nodes": ["tcp://127.0.0.1:1"], "node_token": "nodes",
            "tokens": tokens, "inflight_bytes": 1 << 20, "rpc_timeout_ms": 100});
        serde_json::from_value(at).unwrap()
    }

    /// Why: a tenant through both doors has one ledger and one rate, and a key is asked
    /// about once: the doors `icecore_gateway::open` builds take one `Shared` (one tenancy, and
    /// one for each token), not one each (nothing else would notice a door that built its
    /// own: the nodes count a rate for the cluster while they answer). The HTTP door is built
    /// only to listen.
    #[tokio::test]
    async fn the_doors_hold_one_tenancy_and_one_rate_a_tenant() {
        let mut cfg = config(vec![token("a", &["acme/"]), token("b", &["bolt/"])]);
        cfg.tokens[0].append_bytes_per_s = Some(1000);
        cfg.listen_tcp = Some("127.0.0.1:0".parse().unwrap());
        let counted: crate::MakeAdmit = |_| Counted::new();
        let (none, ..) = crate::doors(&cfg, counted).unwrap();
        assert!(none.is_none(), "no HTTP door that does not listen");
        cfg.listen_http = Some("127.0.0.1:0".parse().unwrap());
        let (http, gw, shared) = crate::doors(&cfg, counted).unwrap();
        let (http, gw) = (http.unwrap(), gw.unwrap());
        assert!(Arc::ptr_eq(&http.shared.admit, &shared.admit));
        assert!(Arc::ptr_eq(&gw.admit, &shared.admit));
        for (i, t) in gw.tenants.iter().enumerate() {
            assert!(Arc::ptr_eq(&t.held, &shared.tenants[i].1), "{i}");
            assert!(Arc::ptr_eq(&t.held, &http.shared.tenants[i].1), "{i}");
            assert!(Arc::ptr_eq(
                &t.held,
                &crate::http::model::tenant_of(&http, i).held
            ));
        }
    }

    /// Why: a tenant's rate is its own token's: a share whose tokens come in another order
    /// than the config's must not give one tenant another's limiter (the join was by
    /// position, checked by length alone: an earlier change §2).
    #[test]
    fn each_tenant_takes_its_own_limiter_whatever_the_order_of_the_share() {
        let mut a = token("a", &["acme/"]);
        a.append_bytes_per_s = Some(1000);
        let mut b = token("b", &["bolt/"]);
        b.append_bytes_per_s = Some(5000);
        let client = icecore_client::Client::connect(&["tcp://127.0.0.1:1"], "nodes").unwrap();
        let counted = Counted::new();
        let share = Shared::new(client, "nodes", &[b.clone(), a.clone()], counted.clone());
        let gw = Gateway::open_with(config(vec![a, b]), share.unwrap());
        for t in &gw.tenants {
            let key = counted.rate_of(&t.held).expect("a rate");
            assert_eq!(key, icecore_node::node::rate_key(&t.cfg.token));
        }
    }

    fn hello(token: &str, node_id: Option<u32>) -> Vec<u8> {
        let h = Hello {
            token: token.into(),
            node_id,
            incarnation: None,
            protocol: None,
        };
        serde_json::to_vec(&h).unwrap()
    }

    /// Why: the door's budget (`inflight_bytes`) bounds what its tenants' requests hold while
    /// a node is asked: a request holds its bytes of it until it is answered, so
    /// requests to a node that is slow to answer wait for room instead of piling up.
    #[tokio::test]
    async fn a_request_holds_its_bytes_of_the_budget_until_it_is_answered() {
        // a node that takes the connection and never answers
        let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node = silent.local_addr().unwrap();
        tokio::spawn(async move {
            let mut held = vec![];
            while let Ok((c, _)) = silent.accept().await {
                held.push(c);
            }
        });
        let mut cfg = config(vec![token("a", &["acme/"])]);
        (cfg.nodes, cfg.rpc_timeout_ms) = (vec![format!("tcp://{node}")], 10_000);
        let gw = open_gw(cfg).unwrap();
        let (client, server) = tokio::io::duplex(1 << 20);
        let (sr, sw) = tokio::io::split(server);
        tokio::spawn(gw.clone().serve_conn(Box::new(sr), Box::new(sw)));
        let log = LogId {
            stream: "acme/s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let batch = Batch::encode(&log, 0, &[(0, &[7u8; 100_000][..])]).unwrap();
        let mut out = BytesMut::new();
        Frame::new(Kind::Hello, 1, hello("a", None).into()).encode_into(&mut out);
        Frame::new(Kind::Append, 2, encode_append(1, &batch)).encode_into(&mut out);
        let (_cr, mut cw) = tokio::io::split(client);
        tokio::io::AsyncWriteExt::write_all(&mut cw, &out)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(gw.admitted.held() > 100_000, "{} held", gw.admitted.held());
    }

    /// Why: an owner counts a majority of the stream's nodes (crates/models/src/owned.rs,
    /// `majority_tail`), and the gateway is one door to them all: it would count one node's
    /// promise as a majority's, and an owner that took over through it lost the events
    /// acknowledged to the one before when that one node froze. The owner's requests are
    /// refused, before any node is asked (its one node here takes no connection).
    #[tokio::test]
    async fn an_owner_s_requests_are_refused_before_any_node_is_asked() {
        let gw = open_gw(config(vec![token("a", &["acme/"])])).unwrap();
        let (client, server) = tokio::io::duplex(1 << 20);
        let (sr, sw) = tokio::io::split(server);
        tokio::spawn(gw.clone().serve_conn(Box::new(sr), Box::new(sw)));
        let stream = "acme/s".to_string();
        let asks = [
            Control::Promise {
                stream: stream.clone(),
                epoch: 1,
            },
            Control::Own {
                stream: stream.clone(),
                epoch: 1,
                log: vec![(1, 0)],
                batch: None,
                gone: 0,
                acked: 0,
                ckpt: None,
            },
            // (a delete fenced at an owner's epoch: the owner's, past this door's count)
            Control::DeleteOwned {
                stream: stream.clone(),
                epoch: 1,
            },
            // (an owner log by its sequence: what readers do not read yet, an earlier change's review)
            Control::FetchLog {
                log: LogId {
                    stream,
                    writer: OWNER.into(),
                    epoch: 1,
                },
                from_seq: 0,
                max_bytes: 1 << 20,
                times: false,
                end: None,
            },
        ];
        let mut out = BytesMut::new();
        Frame::new(Kind::Hello, 1, hello("a", None).into()).encode_into(&mut out);
        for (id, c) in (2..).zip(&asks) {
            let body = serde_json::to_vec(c).unwrap();
            Frame::new(Kind::Control, id, body.into()).encode_into(&mut out);
        }
        let (mut cr, mut cw) = tokio::io::split(client);
        tokio::io::AsyncWriteExt::write_all(&mut cw, &out)
            .await
            .unwrap();
        let mut buf = BytesMut::new();
        let mut ids = vec![];
        for i in 0..=asks.len() {
            let f = read_frame_max(&mut cr, &mut buf, 1 << 20)
                .await
                .unwrap()
                .unwrap();
            if i == 0 {
                assert_eq!(f.kind, Kind::Ack, "the hello's answer");
                continue;
            }
            let why = String::from_utf8_lossy(&f.body).to_string();
            assert_eq!(f.kind, Kind::Error, "{why}");
            assert!(why.contains("forbidden") && why.contains("owned"), "{why}");
            ids.push(f.req_id);
        }
        ids.sort();
        assert_eq!(ids, [2, 3, 4, 5]);
        let refused = gw.counts("acme/").unwrap().refused.load(Ordering::Relaxed);
        assert_eq!(refused, 4);
    }

    /// Why: a config that does not confine a tenant must not start a gateway: an empty token
    /// is anyone's, an empty prefix is every stream, a token given twice is two tenants in
    /// one, and a tenant holding the nodes' token is a tenant the nodes obey.
    #[test]
    fn a_config_that_would_not_confine_a_tenant_is_refused_at_the_open() {
        let open = |tokens| {
            open_gw(config(tokens))
                .map(|_| ())
                .map_err(|e| e.to_string())
        };
        assert!(open(vec![token("a", &["acme/"]), token("b", &["bolt/"])]).is_ok());
        for (bad, why) in [
            (vec![token("", &["acme/"])], "empty"),
            (vec![token("nodes", &["acme/"])], "the nodes' token"),
            (
                vec![token("a", &["acme/"]), token("a", &["bolt/"])],
                "twice",
            ),
            (vec![token("a", &[])], "prefixes"),
            (vec![token("a", &["acme/", ""])], "prefixes"),
            // (the usage ledgers: every tenant's meter)
            (vec![token("a", &["_"])], "usage ledgers"),
            (
                vec![token("a", &["acme/", "_usage/acme/"])],
                "usage ledgers",
            ),
        ] {
            let e = open(bad).unwrap_err();
            assert!(e.contains(why), "{e}");
        }
        let mut zero = token("a", &["acme/"]);
        zero.append_bytes_per_s = Some(0);
        assert!(open(vec![zero]).unwrap_err().contains("rate"));
        let mut c = config(vec![]);
        c.node_token = String::new();
        assert!(open_gw(c).is_err());
        let mut c = config(vec![]);
        c.nodes = vec!["not an address".into()];
        assert!(open_gw(c).is_err());
    }

    proptest! {
        /// Why: a connection is its token's tenant and no other's. Any string that is not
        /// exactly a tenant's token is no one: not the nodes' token (the gateway's own
        /// identity), not a prefix or an extension of a token, and never a hello that claims
        /// to be a node.
        #[test]
        fn a_hello_is_a_tenant_exactly_when_it_carries_that_tenant_s_token(
            tokens in prop::collection::btree_set("[ab]{1,4}", 1..4),
            tried in "[ab]{0,5}",
            node_id in prop::option::of(0u32..3),
        ) {
            let tokens: Vec<String> = tokens.into_iter().collect();
            let cfg = config(tokens.iter().map(|t| token(t, &["acme/"])).collect());
            let gw = open_gw(cfg).unwrap();
            let want = tokens.iter().position(|t| *t == tried).filter(|_| node_id.is_none());
            prop_assert_eq!(gw.authenticate(&hello(&tried, node_id)).ok(), want.map(Who::Token));
            // a key is one only as a client's token that is no tenant's; whether it is taken
            // is the nodes' to say
            let key = format!("pk_acme_k1_{tried}x");
            let who = gw.authenticate(&hello(&key, node_id)).ok();
            prop_assert_eq!(who, node_id.is_none().then(|| Who::Key(key.as_str().into())));
            prop_assert!(gw.authenticate(&hello("nodes", None)).is_err());
            prop_assert!(gw.authenticate(b"not json").is_err());
        }

        /// Why: every gateway must send a stream's requests to the same node first, or a
        /// stream's producers behind two gateways meet two dedup indexes; and the node must
        /// be one of the cluster's.
        #[test]
        fn a_stream_s_first_node_is_one_of_the_nodes_and_the_same_every_time(
            stream in ".{0,20}",
            nodes in 1usize..32,
        ) {
            let at = preferred(&stream, nodes);
            prop_assert!(at < nodes);
            prop_assert_eq!(at, preferred(&stream, nodes));
            // and the node the SDK's own producers start at (`icecore_client`: a hash of the
            // name), so that a stream written through a gateway and by a node's own client
            // meets one dedup index
            let hashed = xxhash_rust::xxh3::xxh3_64(stream.as_bytes()) % nodes as u64;
            prop_assert_eq!(at as u64, hashed);
        }
    }

    /// A node over TCP that takes a hello and answers every other request with `answer`'s
    /// frame (for its req_id); and how many it was asked.
    pub(super) async fn fake_node(
        answer: fn(u64) -> Frame,
    ) -> (
        icecore_wire::transport::Addr,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap())
            .parse()
            .unwrap();
        let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = asked.clone();
        tokio::spawn(async move {
            while let Ok((c, _)) = l.accept().await {
                let count = count.clone();
                tokio::spawn(async move {
                    let (mut r, mut w) = c.into_split();
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = icecore_wire::rpc::read_frame(&mut r, &mut buf).await {
                        let out = match f.kind {
                            Kind::Hello => {
                                let speaks = Bytes::copy_from_slice(&PEER_PROTOCOL.to_le_bytes());
                                Frame::new(Kind::Ack, f.req_id, speaks)
                            }
                            _ => {
                                count.fetch_add(1, Ordering::Relaxed);
                                answer(f.req_id)
                            }
                        };
                        let mut bytes = bytes::BytesMut::new();
                        out.encode_into(&mut bytes);
                        if w.write_all(&bytes).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        (addr, asked)
    }

    /// Why: an operator writes the gateway's config by hand. What it leaves out must take
    /// the documented value, and a field it misspells must stop the gateway, not be ignored
    /// (a misspelt `tokens` would be a gateway that knows no tenant).
    #[test]
    fn a_config_takes_its_defaults_and_refuses_a_field_it_does_not_know() {
        let minimal = r#"{"listen_tcp": "127.0.0.1:7100", "nodes": ["tcp://127.0.0.1:7000"],
            "node_token": "nodes", "tokens": [{"token": "a", "prefixes": ["acme/"]}]}"#;
        let c: Config = serde_json::from_str(minimal).unwrap();
        assert_eq!((c.inflight_bytes, c.rpc_timeout_ms), (256 << 20, 1500));
        assert_eq!((c.max_conns, c.tenant_feeds), (16_384, 4096));
        assert!(c.tls.is_none() && c.tokens[0].read && c.tokens[0].write);
        assert!(open_gw(c).is_ok());
        let misspelt = minimal.replace("node_token", "nodes_token");
        assert!(serde_json::from_str::<Config>(&misspelt).is_err());
    }

    /// Why: where a request goes is by its stream, and a request about no stream has none:
    /// the rule must be the node's own (`need`), so that a request the node treats as a
    /// stream's is sent to that stream's node and checked against that stream.
    #[test]
    fn a_request_s_stream_is_the_one_its_need_names() {
        let s = || "acme/1".to_string();
        let read = Control::ReadCursor {
            stream: s(),
            cursor: vec![],
            max_bytes: 1,
            times: false,
        };
        assert_eq!(stream_of(&read), Some("acme/1"));
        assert_eq!(stream_of(&Control::Delete { stream: s() }), Some("acme/1"));
        assert_eq!(stream_of(&Control::Nodes { stream: s() }), Some("acme/1"));
        assert_eq!(stream_of(&Control::Status), None);
    }
}

/// The frames door's side of `Kind::AppendMany` (crates/models/src/append_many.rs), on a node
/// alone over loopback, against a reference door sent each append alone.
#[cfg(test)]
mod model_latest {
    use super::*;
    use crate::admit::testing::Counted;

    /// A stand-in node: `answer` to `Latest` and `Position`, a refusal to anything else.
    async fn node(answer: ControlResp) -> String {
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        let body = Bytes::from(serde_json::to_vec(&answer).unwrap());
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let body = body.clone();
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = icecore_wire::rpc::read_frame(&mut c, &mut buf).await {
                        let out = match f.kind {
                            Kind::Hello => {
                                let p = PEER_PROTOCOL.to_le_bytes().to_vec();
                                Frame::new(Kind::Ack, f.req_id, p.into())
                            }
                            _ => match serde_json::from_slice(&f.body) {
                                Ok(Control::Latest { .. } | Control::Position { .. }) => {
                                    Frame::new(Kind::ControlResp, f.req_id, body.clone())
                                }
                                _ => Frame::new(Kind::Error, f.req_id, Bytes::from_static(b"no")),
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

    /// Why: a tenant's SDK asks the gateway as one node, and the gateway asked one node of the
    /// stream for its newest values, which can be one a put acknowledged on the other two has
    /// not reached (CI run 47244843651): the gateway merges as many as meet every two, each
    /// key's newest by its order (crates/models/src/latest.rs), wherever the node behind is.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_newest_values_through_the_door_hold_a_put_one_node_missed() {
        let behind = node(ControlResp::Latest {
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
        let (a, b) = (node(held()).await, node(held()).await);
        for nodes in [[&behind, &a, &b], [&a, &behind, &b], [&a, &b, &behind]] {
            let config = format!(
                r#"{{"nodes": {}, "node_token": "tok",
                    "tokens": [{{"token": "acme", "prefixes": ["acme/"]}}]}}"#,
                serde_json::to_string(&nodes).unwrap()
            );
            let cfg: Config = serde_json::from_str(&config).unwrap();
            let admit = Counted::new();
            let shared = Shared::open(&cfg, move |_| admit as Arc<dyn Admit>).unwrap();
            let gw = Gateway::open_with(cfg, shared);
            let at = gw
                .spawn_listener("127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            let sdk = icecore_client::Client::connect(&[format!("tcp://{at}")], "acme").unwrap();
            let got = sdk.latest("acme/s").await.unwrap();
            let want = vec![
                (vec![1], Bytes::from_static(&[2])),
                (vec![2], Bytes::from_static(&[9])),
            ];
            let at = nodes.iter().position(|n| *n == &behind);
            assert_eq!(got, want, "the node behind at {at:?}");
        }
    }

    /// Why: a tenant's SDK reopens its group through the gateway as through one node, and the
    /// gateway asked one node, which can be one that missed the commit (the one-node read
    /// Jepsen's cursor workload caught; a late commit is the ordering rule's,
    /// `MC_resume_node_time`): it reads as many as meet every two copies of a commit and
    /// answers the newest by its order (the Resume model in crates/models/src/consumers.rs),
    /// wherever the node behind is.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_group_reopens_through_the_door_at_a_commit_one_node_missed() {
        let at = |seq, time| ControlResp::Cursor {
            cursor: Some(vec![("w".into(), 1, seq)]),
            order: vec![(time, "w".into(), 1, 0)],
            generation: 0,
        };
        let behind = node(at(15, 1)).await;
        let (a, b) = (node(at(18, 2)).await, node(at(18, 2)).await);
        for nodes in [[&behind, &a, &b], [&a, &behind, &b], [&a, &b, &behind]] {
            let config = format!(
                r#"{{"nodes": {}, "node_token": "tok",
                    "tokens": [{{"token": "acme", "prefixes": ["acme/"]}}]}}"#,
                serde_json::to_string(&nodes).unwrap()
            );
            let cfg: Config = serde_json::from_str(&config).unwrap();
            let admit = Counted::new();
            let shared = Shared::open(&cfg, move |_| admit as Arc<dyn Admit>).unwrap();
            let gw = Gateway::open_with(cfg, shared);
            let door = gw
                .spawn_listener("127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            let sdk = icecore_client::Client::connect(&[format!("tcp://{door}")], "acme").unwrap();
            let start = icecore_client::Start::Committed {
                or: Box::new(icecore_client::Start::Beginning),
            };
            let c = sdk.consumer("acme/s", "g", start).await.unwrap();
            let got: Vec<u64> = c.cursor().values().copied().collect();
            let at = nodes.iter().position(|n| *n == &behind);
            assert_eq!(got, [18], "the node behind at {at:?}");
        }
    }
}

#[cfg(test)]
mod model_append_many {
    use super::*;
    use icecore_node::node::{LocalNode as Node, NodeConfig};
    use icecore_wire::rpc::RpcClient;
    use icecore_wire::transport::Addr;
    use proptest::prelude::*;

    /// A door to a node alone, for tenant `acme` (`acme/`), and a tenant's connection to it,
    /// past its hello, with the protocol the hello's answer said.
    async fn door(dir: &std::path::Path) -> (Arc<Node>, RpcClient, u32) {
        let (_held, at) = icecore_node::test_util::reserve();
        let mut node = NodeConfig::single(0, "d0", dir.into(), "tok".into());
        (node.segment_size, node.listen_tcp) = (1 << 20, Some(at));
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (c, speaks) = open_door(&format!("tcp://{at}")).await;
        (node, c, speaks)
    }

    /// A tenant's connection to a gateway in front of the node at `nodes`, and the protocol
    /// the door speaks.
    async fn open_door(nodes: &str) -> (RpcClient, u32) {
        let config = format!(
            r#"{{"nodes": ["{nodes}"], "node_token": "tok",
                "tokens": [{{"token": "acme", "prefixes": ["acme/"]}}]}}"#
        );
        let gw = open_gw(serde_json::from_str(&config).unwrap()).unwrap();
        let door = gw
            .spawn_listener("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let addr: Addr = format!("tcp://{door}").parse().unwrap();
        let c = icecore_wire::transport::connect(&addr, Duration::from_secs(5))
            .await
            .unwrap();
        let hello = Hello {
            token: "acme".into(),
            node_id: None,
            incarnation: None,
            protocol: None,
        };
        let hello = Bytes::from(serde_json::to_vec(&hello).unwrap());
        let speaks = c
            .call(Kind::Hello, hello, Duration::from_secs(5))
            .await
            .unwrap();
        (c, peer_protocol(&speaks.body).unwrap())
    }

    /// What the door answers a tenant who asks where `acme/0` is.
    async fn nodes_said(c: &RpcClient) -> ControlResp {
        let q = Control::Nodes {
            stream: "acme/0".into(),
        };
        let body = Bytes::from(serde_json::to_vec(&q).unwrap());
        let f = c
            .call(Kind::Control, body, Duration::from_secs(5))
            .await
            .unwrap();
        serde_json::from_slice(&f.body).unwrap()
    }

    /// Why: a tenant's SDK consumer keeps the ids it delivered for its nodes' dedup
    /// window, which it learns from where its stream is; to a tenant every stream is "here",
    /// so the door says its nodes' window. One its node does not say (a node of a version
    /// before it, or an answer that is not where the stream is) it says none of.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_door_says_its_nodes_dedup_window_where_a_stream_is() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, at) = icecore_node::test_util::reserve();
        let mut node = NodeConfig::single(0, "d0", dir.path().into(), "tok".into());
        (node.segment_size, node.listen_tcp) = (1 << 20, Some(at));
        (node.dedup_window_ms, node.dedup_max_entries) = (Some(60_000), 7);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (c, _) = open_door(&format!("tcp://{at}")).await;
        let ControlResp::Nodes { nodes, dedup } = nodes_said(&c).await else {
            panic!("not where the stream is");
        };
        assert_eq!((nodes.len(), dedup), (1, Some((60_000, 7))));
        // a node that answers otherwise
        let other = |id| {
            let no = serde_json::to_vec(&ControlResp::Scope { scope: None }).unwrap();
            Frame::new(Kind::ControlResp, id, Bytes::from(no))
        };
        let (addr, _) = props::fake_node(other).await;
        // and one that does not answer at all
        for nodes in [addr.to_string(), "tcp://127.0.0.1:1".into()] {
            let (c, _) = open_door(&nodes).await;
            let ControlResp::Nodes { nodes, dedup } = nodes_said(&c).await else {
                panic!("not where the stream is");
            };
            assert_eq!((nodes.len(), dedup), (1, None));
        }
    }

    /// Why: `Control::ScopeOf` says what any tenant's key opens, from a digest: the nodes
    /// answer it to the cluster's token alone, and the gateway asks it under that token. A
    /// tenant's connection to the door that sends it is refused, and nothing is asked of a
    /// node for it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tenant_s_scope_of_is_refused_at_the_door() {
        let dir = tempfile::tempdir().unwrap();
        let (_node, c, _) = door(dir.path()).await;
        let q = Control::ScopeOf {
            tenant: "acme".into(),
            key: "k1".into(),
            digest: [1; 32],
        };
        let body = Bytes::from(serde_json::to_vec(&q).unwrap());
        let said = c.call(Kind::Control, body, Duration::from_secs(5)).await;
        let said = said.map(|f| (f.kind, String::from_utf8_lossy(&f.body).to_string()));
        let refused = match &said {
            Err(e) => e.to_string().contains("forbidden"),
            Ok((kind, body)) => *kind == Kind::Error && body.contains("forbidden"),
        };
        assert!(refused, "{said:?}");
    }

    /// An append's body: `0`, `1` the tenant's streams, `2` another tenant's; `other`: other
    /// bytes under the same identity; `junk`: no batch at all.
    fn append(stream: u8, seq: u8, other: bool, junk: bool) -> Bytes {
        if junk {
            return Bytes::from_static(&[1]);
        }
        let log = LogId {
            stream: ["acme/0", "acme/1", "bolt/0"][stream as usize].into(),
            writer: "w".into(),
            epoch: 1,
        };
        let payload: &[u8] = if other { b"y" } else { b"x" };
        encode_append(
            1,
            &Batch::encode(&log, seq as u64, &[(0, payload)]).unwrap(),
        )
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(8))]

        /// Why: a tenant's SDK sends the door every append waiting in one frame, and the door
        /// must hold each to the tenant's checks (its prefixes, its quota and rate) as it holds
        /// an `Append`: a frame let past a check one of its appends would not pass alone writes
        /// where the tenant may not. The door's hello says the protocol; each ack of a frame is
        /// the status the reference door gives the same append alone, in its place; a frame that
        /// does not parse is refused whole; and the node holds what the reference's holds.
        #[test]
        fn each_append_of_a_tenant_s_frame_meets_the_checks_of_an_append(
            frames in prop::collection::vec(
                prop::collection::vec(
                    (0u8..3, 0u8..3, prop::bool::weighted(0.15), prop::bool::weighted(0.1)),
                    1..6,
                ),
                1..4,
            ),
        ) {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
            rt.block_on(async {
                let (d, e) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
                let ((many, mc, protocol), (one, oc, _)) = (door(d.path()).await, door(e.path()).await);
                prop_assert_eq!(protocol, PEER_PROTOCOL);
                let t = Duration::from_secs(10);
                for f in &frames {
                    // (one batch of a stream in a frame, maybe twice: two of one writer's, side by
                    // side, reach its node in either order, as two appends from two connections
                    // do, and the one ahead of its turn waits for a retry)
                    let first = |s: u8| f.iter().find(|x| x.0 == s).unwrap();
                    let parts: Vec<Bytes> = (f.iter())
                        .map(|&(s, _, _, j)| append(s, first(s).1, first(s).2, j))
                        .collect();
                    let body = encode_append_many(&parts);
                    let cut = mc.raw(Kind::AppendMany, body.slice(..body.len() - 1), t).await.unwrap();
                    prop_assert_eq!(cut.kind, Kind::Error);
                    let answer = mc.call(Kind::AppendMany, body, t).await.unwrap();
                    let acks = decode_acks(answer.body, parts.len()).unwrap();
                    for (p, a) in parts.iter().zip(&acks) {
                        let alone = Ack::decode(oc.call(Kind::Append, p.clone(), t).await.unwrap().body).unwrap();
                        // (`Ok` or `Duplicate` as the copies of an append in a frame reach the
                        // node: the door sends them on side by side)
                        let status = |a: &Ack| if a.is_success() { AckStatus::Ok } else { a.status };
                        prop_assert_eq!(status(a), status(&alone), "{:?}", p);
                    }
                }
                for s in ["acme/0", "acme/1", "bolt/0"] {
                    let held = |n: &Node| n.store.read_cursor(s, &Default::default(), 1 << 20).unwrap().0;
                    prop_assert_eq!(held(&many), held(&one), "{}", s);
                }
                Ok(())
            })?;
        }
    }
}

/// What the frames door asks of its tenancy (`admit::Admit`), on a node alone over loopback.
#[cfg(test)]
mod model_admit {
    use super::*;
    use crate::admit::testing::{Counted, Room};
    use icecore_node::node::{LocalNode as Node, NodeConfig};
    use icecore_wire::client::Fed;
    use icecore_wire::transport::Addr;

    fn batch(stream: &str, payload: &[u8]) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, 0, &[(0, payload)]).unwrap()
    }

    /// Why: a tenant through the frames door is admitted and metered by its tenancy whatever
    /// it asks: an append's events, a read's and a feed's events as the reader rebuilds them,
    /// and a feed as a request. A key's tenant is whoever the tenancy says (`Admit::key`): it
    /// writes under its own prefix and is held to its quota (refused, and counted refused).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn each_request_through_the_door_is_admitted_and_metered_by_its_tenancy() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = NodeConfig::single(0, "d0", dir.path().into(), "tok".into());
        (node.segment_size, node.listen_tcp) = (1 << 20, Some(node_at));
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let config = format!(
            r#"{{"nodes": ["tcp://{node_at}"], "node_token": "tok",
                "tokens": [{{"token": "acme", "prefixes": ["acme/"]}}]}}"#
        );
        let cfg: Config = serde_json::from_str(&config).unwrap();
        let counted = Counted::new();
        counted.grant("pk_kilo_k1_s3cret", "kilo/", Room::None);
        counted.grant("pk_lima_k1_s3cret", "lima/", Room::Full);
        let admit = counted.clone();
        let shared = Shared::open(&cfg, move |_| admit as Arc<dyn Admit>).unwrap();
        let gw = Gateway::open_with(cfg, shared);
        let at = gw.spawn_listener("127.0.0.1:0".parse().unwrap()).await;
        let addr: Addr = format!("tcp://{}", at.unwrap()).parse().unwrap();
        let through = |token: &str| MeshClient::new(vec![addr.clone()], token.into()).unwrap();
        let (acme, used) = (through("acme"), |p: &str, u| counted.used(p, u));
        // an append, metered as its events
        acme.append(0, &batch("acme/s", b"hello"), 1).await.unwrap();
        assert_eq!(used("acme/", Use::AppendedEvents), 1);
        assert_eq!(used("acme/", Use::AppendedBytes), 5);
        // a read: its events as the reader gets them
        let read = Control::ReadCursor {
            stream: "acme/s".into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let body = Bytes::from(serde_json::to_vec(&read).unwrap());
        let got = acme.call(0, Kind::Control, body).await.unwrap();
        assert_eq!(got.kind, Kind::Batches);
        assert_eq!(used("acme/", Use::ReadBytes), 5);
        // (and one that asks for its batches' node times: the same events, metered the same)
        let timed = Control::ReadCursor {
            stream: "acme/s".into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: true,
        };
        let body = Bytes::from(serde_json::to_vec(&timed).unwrap());
        let got = acme.call(0, Kind::Control, body).await.unwrap();
        assert_eq!(got.kind, Kind::TimedBatches);
        assert_eq!(used("acme/", Use::ReadBytes), 10);
        // a feed of one stream and of several: each a request, its events read
        let requests = used("acme/", Use::Requests);
        let mut tail = acme.tail(0, "acme/s", vec![]).await.unwrap();
        let mut many = acme.subscribe_many(0, &["acme/s".into()]).await.unwrap();
        // (each from now, once it has joined: the append after them is what they read)
        let joined = tokio::time::timeout(Duration::from_secs(10), many.next()).await;
        assert!(matches!(joined.unwrap(), Some(Ok(Fed::Changed(_)))));
        let mut log = LogId {
            stream: "acme/s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        log.epoch = 2;
        let next = Batch::encode(&log, 0, &[(0, &b"again"[..])]).unwrap();
        acme.append(0, &next, 1).await.unwrap();
        let wait = Duration::from_secs(10);
        let bytes = |b: &Batch| b.events().map(|e| e.payload.len()).sum::<usize>() as u64;
        let again = |b: &Batch| b.events().any(|e| &e.payload[..] == b"again");
        let mut sent = 0;
        // (each feed sends from where it stands, up to the append)
        let tailed = async {
            loop {
                let b = tail.next().await.unwrap().unwrap();
                sent += bytes(&b);
                if again(&b) {
                    return;
                }
            }
        };
        tokio::time::timeout(wait, tailed).await.unwrap();
        let fed = async {
            loop {
                if let Some(Ok(Fed::Batch(b))) = many.next().await {
                    sent += bytes(&b);
                    if again(&b) {
                        return;
                    }
                }
            }
        };
        tokio::time::timeout(wait, fed).await.unwrap();
        assert_eq!(
            used("acme/", Use::Requests) - requests,
            3,
            "two feeds, an append"
        );
        assert_eq!(used("acme/", Use::ReadBytes), 10 + sent);
        // a key's tenant: its own prefix, its quota
        let kilo = through("pk_kilo_k1_s3cret");
        kilo.append(0, &batch("kilo/s", b"k"), 1).await.unwrap();
        assert!(kilo.append(0, &batch("acme/k", b"k"), 1).await.is_err());
        assert_eq!(used("kilo/", Use::AppendedEvents), 1);
        let lima = through("pk_lima_k1_s3cret");
        assert!(lima.append(0, &batch("lima/s", b"l"), 1).await.is_err());
        let refused = gw.counts("lima/").unwrap().refused.load(Ordering::Relaxed);
        // a tenancy that counts no bytes (a Community gateway's): its requests are served, and
        // what they carry is not worked out for it
        counted.grant("pk_mike_k1_s3cret", "mike/", Room::None);
        counted.unmetered("mike/");
        let mike = through("pk_mike_k1_s3cret");
        mike.append(0, &batch("mike/s", b"mute"), 1).await.unwrap();
        let read = Control::ReadCursor {
            stream: "mike/s".into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let body = Bytes::from(serde_json::to_vec(&read).unwrap());
        let got = mike.call(0, Kind::Control, body).await.unwrap();
        assert_eq!(got.kind, Kind::Batches);
        for u in [
            Use::AppendedEvents,
            Use::AppendedBytes,
            Use::AppendedWireBytes,
            Use::ReadBytes,
        ] {
            assert_eq!(used("mike/", u), 0, "{u:?}");
        }
        assert_eq!(refused, 1);
        // a commit is a record on every node of the stream: admitted as an append is (as the
        // HTTP door admits it), so a tenant at its quota commits nothing
        let commit = |stream: &str| Control::Commit {
            group: "g".into(),
            stream: stream.into(),
            cursor: vec![],
            generation: 0,
        };
        let body = |c: &Control| Bytes::from(serde_json::to_vec(c).unwrap());
        counted.grant("pk_kilo_k2_s3cret", "kilo/", Room::Full);
        let committed = kilo.call(0, Kind::Control, body(&commit("kilo/s"))).await;
        assert_eq!(committed.unwrap().kind, Kind::ControlResp);
        let full = through("pk_kilo_k2_s3cret");
        let at_quota = full.call(0, Kind::Control, body(&commit("kilo/s"))).await;
        let e = format!("{:#}", at_quota.unwrap_err());
        assert!(e.contains("quota"), "{e}");
        drop(node);
    }

    /// Why: a commit is a record on every node of the stream: through the frames door, as
    /// through HTTP, a tenant's commits count against its rate, and past the longest wait one
    /// is refused, saying so, before it reaches a node.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tenant_s_commits_through_the_door_count_against_its_rate() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = icecore_node::test_util::reserve();
        let mut node = NodeConfig::single(0, "d0", dir.path().into(), "tok".into());
        (node.segment_size, node.listen_tcp) = (1 << 20, Some(node_at));
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let rate = crate::http::CLAIM_BYTES;
        let config = format!(
            r#"{{"nodes": ["tcp://{node_at}"], "node_token": "tok",
                "tokens": [{{"token": "slow", "prefixes": ["slow/"], "append_bytes_per_s": {rate}}}]}}"#
        );
        let cfg: Config = serde_json::from_str(&config).unwrap();
        let shared = Shared::open(&cfg, |_| Counted::new() as Arc<dyn Admit>).unwrap();
        let gw = Gateway::open_with(cfg, shared);
        let at = gw.spawn_listener("127.0.0.1:0".parse().unwrap()).await;
        let addr: Addr = format!("tcp://{}", at.unwrap()).parse().unwrap();
        let slow = MeshClient::new(vec![addr], "slow".into()).unwrap();
        slow.append(0, &batch("slow/s", b"x"), 1).await.unwrap();
        let mut said = vec![];
        for i in 0..8 {
            let commit = Control::Commit {
                group: format!("g{i}"),
                stream: "slow/s".into(),
                cursor: vec![],
                generation: 0,
            };
            let body = Bytes::from(serde_json::to_vec(&commit).unwrap());
            let got = slow.call(0, Kind::Control, body).await;
            said.push(got.map(|f| f.kind).map_err(|e| format!("{e:#}")));
        }
        assert_eq!(said[0], Ok(Kind::ControlResp), "{said:?}");
        let refused = |r: &Result<Kind, String>| r.as_ref().is_err_and(|e| e.contains("rate"));
        assert!(said.iter().any(refused), "{said:?}");
        drop(node);
    }

    /// Why: the frames door this crate opens is the Community gateway's (`admit::Operator`):
    /// its operator's tokens open it, and a token's rate refuses it, naming the Enterprise
    /// gateway.
    #[test]
    fn the_frames_door_this_crate_opens_serves_the_operator_s_tokens_alone() {
        let cfg = |rate: Option<u64>| {
            serde_json::from_value(serde_json::json!({
                "nodes": ["tcp://127.0.0.1:1"], "node_token": "tok",
                "tokens": [{"token": "acme", "prefixes": ["acme/"], "append_bytes_per_s": rate}],
            }))
            .unwrap()
        };
        assert!(Gateway::open(cfg(None)).is_ok());
        let e = Gateway::open(cfg(Some(1000))).map(|_| ()).unwrap_err();
        assert!(format!("{e:#}").contains("Enterprise"), "{e:#}");
    }
}
