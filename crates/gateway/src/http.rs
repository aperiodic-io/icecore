//! The HTTP door (see the crate's header for the requests).
//!
//! - **The gateway is the writer** of a stream appended to over HTTP: one `Producer` a stream
//!   (`Http::writer`), context extents on, a writer log named after this gateway process. A
//!   stream's appends through one gateway go one at a time, in the order they arrive; through
//!   two gateways they are two writer logs, each with its own arena.
//! - **An append is stored at least once.** The client has no identity to retry under: one
//!   whose answer was lost and who sends the event again stores it twice. The SDK's producer
//!   is the exactly-once path.
//! - **Unless the client encoded it.** A client with the codec (`Content-Type: EXTENTS`) is
//!   its own writer log's encoder, and names each event's batch in its `Idempotency-Key`
//!   (`<writer>:<epoch>:<seq>`). The door checks the bytes (`extents::check`) and sends them
//!   as that batch, a function of the request alone: a retry through any gateway, a
//!   restarted one too, is a duplicate (the Door model in crates/models/src/client.rs). The answer's `next_seq` is
//!   the key of the log's next event. A 409 says the key names other bytes: nothing of the
//!   request is stored, and the event goes again in a new writer log, from a reset.
//! - **A position is a page's.** A read answers with the position after the events it gave,
//!   and a tail sends each read as one message whose id is that position, so a client that
//!   reconnects with `Last-Event-ID` gets the next message and none again.
//! - **Or the client owns the stream** (`Http::claim`, `Http::owned_append`): the door takes
//!   it over on the client's behalf and holds the owner under its epoch (`Owners`); an append
//!   of an epoch it does not hold is refused, never served by an owner rebuilt
//!   (the design notes, O2).
//! - **Every stream here is an extents stream.** A reader gets an error for a stream that was
//!   written without the mode (by an SDK that did not set it).
use crate::Config;
use crate::admit::{self, Grant, Use};
use crate::frames::Shared;
use anyhow::Result;
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use bytes::Bytes;
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::header::{self, AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, HeaderValue};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use icecore_client::owned::{ControlEvent, ForkRefused, Owner};
use icecore_client::{Client, Consumer, Cursor, Event, Producer};
use icecore_node::keys::LEDGER;
use icecore_node::node::{TokenConfig, constant_time_eq};
use icecore_wire::client::Refused;
use icecore_wire::cursor::{cursor_from_wire, cursor_to_wire};
use icecore_wire::proto::{OWNER, Refused as OwnerRefused, WireCursor};
use icecore_wire::rpc::Meter;
use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

// (a child of this module's, for the door's own parts: `Http`, `Tenant`, `Refusal`)
#[path = "proxy.rs"]
pub mod proxy;
mod route;
pub use route::*;
mod refusal;
pub use refusal::*;
mod owners;
pub(crate) use owners::*;
mod append;
mod body;
mod owned;
mod read;
mod tailing;
use tailing::*;

pub(crate) type Body = BoxBody<Bytes, Infallible>;

/// Most bytes of one event appended over HTTP. A larger one is the SDK's (it sends an event
/// in chunks as it reads it; here the whole body is held while it is encoded).
pub const MAX_EVENT: usize = 64 << 20;
/// The content type of an append whose body is an event the client encoded
/// (`icecore_wire::extents::Encoder::encode`), sent with its `Idempotency-Key`.
pub const EXTENTS: &str = "application/x-icecore-extents";
/// Bytes of stored batches a read looks at by default, and at most. What a page holds is
/// bounded apart from it: the events of a read rebuild to about
/// `icecore_client::POLL_REBUILT_BYTES` at most (and one event whatever its size), and the
/// page's position is after the last of them.
pub const READ_BYTES: u32 = 1 << 20;
const MAX_READ_BYTES: u32 = 8 << 20;
/// Most bytes of a stream's name: what the nodes store (a longer one could be routed and
/// never appended to).
pub(crate) const MAX_NAME: usize = icecore_wire::proto::MAX_NAME;
/// Tails open at once: each holds its stream's arena while it follows it. (Eight tenants at
/// `TENANT_TAILS` fill the door.)
const MAX_TAILS: usize = 1024;
/// Tails a tenant's token has open at once: no tenant holds all of the door's.
pub const TENANT_TAILS: usize = 128;
/// Bytes of stored batches one digest request reads at most: it covers what it read, and its
/// position says where that ends.
const DIGEST_BYTES: u32 = 256 << 20;
/// A tail with nothing to send says so this often, so that a dead connection is noticed.
const KEEP_ALIVE: Duration = Duration::from_secs(15);

/// An owner this door holds, and the arena its client's encoded events are decoded against:
/// the decoder of the events since the client's last reset, and where that reset is (None:
/// the next encoded event must be a reset).
// Limitation: a decoder an owner, up to the codec's arena bound each; drop idle ones if owners pile up
struct Held {
    owner: Owner,
    arena: Option<(icecore_wire::extents::Decoder, u64)>,
}

struct Writer {
    producer: Producer,
    /// On tokio's clock, as the door's look at idle writers (`spawn_listener`) is.
    used: tokio::time::Instant,
    /// What the producer held when it was last counted (`Producer::extent_bytes`), and the
    /// door's total it is counted in (`Http::held`): taken off when the writer goes.
    bytes: usize,
    held: Arc<AtomicUsize>,
}

impl Writer {
    /// Counts what the producer holds now in the door's total.
    fn count(&mut self) {
        let now = self.producer.extent_bytes();
        self.held.fetch_add(now, Ordering::Relaxed);
        self.held.fetch_sub(self.bytes, Ordering::Relaxed);
        self.bytes = now;
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        self.held.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// Who a request is from: the holder of one of the config's tokens, or of a key the control
/// plane issued, as the nodes say it is now (`Http::tenant`).
pub(crate) struct Tenant {
    pub(crate) cfg: TokenConfig,
    /// Its rate, quotas and ledger (`Admit::held`).
    pub(crate) held: Arc<dyn admit::Held>,
    /// Its key, if it came with one: a tail asks about it again as it goes.
    key: Option<Key>,
    /// When the share link it came with expires (Unix seconds): a tail ends then.
    expires_s: Option<u64>,
    /// `TENANT_TAILS`: a token's own, or the one of a key's tenant (`Http::places`).
    pub(crate) tails: Arc<Semaphore>,
}

impl Tenant {
    /// Adds `n` to what the tenant used (`Held::meter`).
    pub(crate) fn meter(&self, what: Use, n: u64) {
        self.held.meter(what, n);
    }
}

/// The tails of a tenant that comes with keys, and of the links it gave (`Http::places`).
type Places = (Arc<Semaphore>, Arc<Semaphore>);

/// The bytes of events sent to a reader, as it got them.
pub(crate) fn read_bytes(events: &[Event]) -> u64 {
    events.iter().map(|e| e.payload.len() as u64).sum()
}

/// A key a request came with: its token, or the one that gave its share link, by name (the
/// link holds no secret). Asked about while it is used (`Http::taken`).
#[derive(Clone)]
enum Key {
    Token(String),
    Link(crate::share::KeyOf),
}

/// A product served at paths of its own above the door's routes (Durable Streams, the LLM
/// proxy, MCP, A2A, OTLP), with its own state: the door asks each in order (`Http::serve`,
/// after `/health`, `/ui` and a preflight, before its own routes), and the first that takes
/// a request answers it. A product's code reaches its state by `Http::part`.
pub trait Adapter: std::any::Any + Send + Sync {
    /// Takes `req` if it is this product's (Err gives it back, as it came, moved not copied),
    /// to answer it on `door`.
    #[allow(clippy::result_large_err)]
    fn take(&self, door: &Arc<Http>, req: Request<Incoming>) -> Result<Answer, Request<Incoming>>;
}

/// An adapter's answer to a request it took.
pub type Answer = futures_util::future::BoxFuture<'static, Result<Response<Body>, Refusal>>;

/// What makes the products a door serves (`Adapter`), in the order it asks them, of `cfg`.
pub type Products = fn(&Config) -> Result<Vec<Arc<dyn Adapter>>>;

pub struct Http {
    pub(crate) client: Client,
    /// The products served above the door's routes, in the order they are asked.
    adapters: Vec<Arc<dyn Adapter>>,
    tenants: Vec<Arc<Tenant>>,
    /// The tenancy and the tokens', as the frames door holds them too.
    pub shared: Shared,
    /// The tails of each tenant that comes with keys (`TENANT_TAILS` over all of them), and of
    /// the links it gave (`LINK_TAILS`), by its prefix.
    places: parking_lot::Mutex<HashMap<String, Places>>,
    /// The bytes of requests held (the frames door holds its own: `Shared`).
    pub(crate) admitted: Meter,
    /// The owners of the streams claimed through this door.
    owners: parking_lot::Mutex<Owners<Held>>,
    /// The sessions this door writes: a producer each, with the stream's arena.
    writers: parking_lot::Mutex<crate::lru::Lru<String, Arc<tokio::sync::Mutex<Writer>>>>,
    pub(crate) open_streams: usize,
    /// The bytes the writers hold together, and the most they may (`Config::writers_bytes`).
    held: Arc<AtomicUsize>,
    writers_bytes: usize,
    /// `Config::writer_idle_ms`.
    writer_idle: Duration,
    /// This process as a writer: two gateways are two writers of a stream.
    writer: String,
    /// `Config::body_timeout_ms`.
    pub(crate) body_timeout: Duration,
    /// `Config::tail_max_ms` (None: 0, tails last).
    pub(crate) tail_max: Option<Duration>,
    /// `Config::write_timeout_ms` (`icecore_node::stalled::Stalled`).
    write_timeout: Duration,
    pub(crate) tails: Arc<Semaphore>,
    conns: Arc<Semaphore>,
    pub(crate) tls: Option<icecore_node::node::TlsConfig>,
    /// `KEEP_ALIVE` (a field for its test, which does not wait that long).
    pub keep_alive: Duration,
    /// `FORK_TIMEOUT` (a field for its test).
    pub(crate) fork_timeout: Duration,
    /// `Config::share_secret`: the key of the share links (`share`); None: none are given.
    pub(crate) share_secret: Option<Vec<u8>>,
    /// `Config::cors_origins`.
    pub(crate) cors_origins: Vec<String>,
    /// `DIGEST_BYTES` (a field for its test).
    digest_bytes: u32,
}

/// Tails a tenant's share links have open at once: links are public, and hold none of the
/// tenant's own `TENANT_TAILS`.
pub const LINK_TAILS: usize = TENANT_TAILS / 4;
// (a smaller pool than the tenant's own, and some)
const _: () = assert!(LINK_TAILS > 0 && LINK_TAILS < TENANT_TAILS);

/// The viewer (`GET /ui`): one page, no build step.
const UI: &str = include_str!("ui.html");

/// The viewer's content security policy: its own script and styles (by their hashes) and no
/// others, requests to this door alone, and no page that frames it.
static UI_CSP: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    let hash = |tag: &str| {
        let inner = UI.split_once(&format!("<{tag}>"));
        let inner = inner.and_then(|(_, s)| s.split_once(&format!("</{tag}>")));
        let inner = inner.unwrap_or_else(|| panic!("the page has its {tag}")).0;
        STANDARD.encode(ring::digest::digest(
            &ring::digest::SHA256,
            inner.as_bytes(),
        ))
    };
    format!(
        "default-src 'none'; script-src 'sha256-{}'; style-src 'sha256-{}'; \
         connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
        hash("script"),
        hash("style")
    )
});

/// A request with a share link that is not a read, a tail or a digest of its stream.
pub const SHARE_ONLY_READS: &str = "a share link reads, tails and digests its stream: nothing else";

/// Whether `req` comes with a share link (`Icecore-Share`, or `?share=`): a product's request
/// with one is refused 403 (`SHARE_ONLY_READS`), never served by the token it also names.
pub fn names_a_share(req: &Request<Incoming>) -> bool {
    let query = params(req.uri().query().unwrap_or("")).unwrap_or_default();
    req.headers().contains_key("icecore-share") || query.contains_key("share")
}

/// The fewest bytes of a `share_secret`: an HMAC-SHA256 key of less is weaker than its tag.
pub const MIN_SHARE_SECRET: usize = 32;

impl Http {
    pub fn open(cfg: &Config) -> Result<Arc<Http>> {
        let shared = Shared::open(cfg, crate::DEFAULT_ADMIT)?;
        Http::open_with(cfg, shared, crate::PRODUCTS)
    }

    /// `open`, holding with the frames door what they `share` (`icecore_gateway::open`), and
    /// serving the products `products` makes.
    pub fn open_with(cfg: &Config, shared: Shared, products: Products) -> Result<Arc<Http>> {
        let client = shared.client.clone();
        // (a gateway's own writer: no two gateways, and no two starts of one, share it)
        let nonce: u64 = rand::random();
        let share_secret = cfg.share_secret.as_ref().map(|s| s.as_bytes().to_vec());
        anyhow::ensure!(
            share_secret
                .as_ref()
                .is_none_or(|s| s.len() >= MIN_SHARE_SECRET),
            "share_secret is at least {MIN_SHARE_SECRET} bytes"
        );
        let mut door = Http {
            adapters: products(cfg)?,
            places: Default::default(),
            share_secret,
            cors_origins: cfg.cors_origins.clone(),
            shared,
            admitted: Meter::new(cfg.inflight_bytes),
            client,
            tenants: vec![],
            writers: Default::default(),
            owners: parking_lot::Mutex::new(Owners::new(cfg.open_streams.max(1))),
            open_streams: cfg.open_streams.max(1),
            held: Default::default(),
            writers_bytes: cfg.writers_bytes,
            writer_idle: Duration::from_millis(cfg.writer_idle_ms.max(1)),
            writer: format!("http-{nonce:016x}"),
            body_timeout: Duration::from_millis(cfg.body_timeout_ms.max(1)),
            tail_max: (cfg.tail_max_ms > 0).then(|| Duration::from_millis(cfg.tail_max_ms)),
            write_timeout: Duration::from_millis(cfg.write_timeout_ms.max(1)),
            tails: Arc::new(Semaphore::new(MAX_TAILS)),
            conns: Arc::new(Semaphore::new(crate::frames::MAX_CONNS)),
            tls: cfg.tls.clone(),
            keep_alive: KEEP_ALIVE,
            fork_timeout: FORK_TIMEOUT,
            digest_bytes: DIGEST_BYTES,
        };
        for (t, held) in door.shared.tenants.clone() {
            let tenant = Tenant {
                cfg: t,
                held,
                key: None,
                expires_s: None,
                tails: Arc::new(Semaphore::new(TENANT_TAILS)),
            };
            door.tenants.push(Arc::new(tenant));
        }
        Ok(Arc::new(door))
    }

    /// The state of product `T`, which this door serves: called by `T`'s own code alone.
    pub fn part<T: Adapter>(&self) -> &T {
        let mut all = self
            .adapters
            .iter()
            .map(|a| a.as_ref() as &dyn std::any::Any);
        all.find_map(|a| a.downcast_ref())
            .expect("a product this door serves")
    }

    /// `part`, to change before the door serves (`Arc::get_mut`): its tests' settings.
    pub fn part_mut<T: Adapter>(&mut self) -> &mut T {
        let all = self.adapters.iter_mut().filter_map(Arc::get_mut);
        let mut all = all.map(|a| a as &mut dyn std::any::Any);
        all.find_map(|a| a.downcast_mut())
            .expect("a product this door serves, held once")
    }

    /// The tails of the tenant under `prefix` that comes with keys, and of its links.
    fn places(&self, prefix: &str) -> Places {
        let new = || {
            let tails = Arc::new(Semaphore::new(TENANT_TAILS));
            (tails, Arc::new(Semaphore::new(LINK_TAILS)))
        };
        self.places
            .lock()
            .entry(prefix.into())
            .or_insert_with(new)
            .clone()
    }

    /// Listens at `at`, and returns where (the config may ask for port 0).
    pub async fn spawn_listener(self: &Arc<Self>, at: SocketAddr) -> Result<SocketAddr> {
        Ok(self.listen(self.bind(at).await?))
    }

    /// The socket at `at` and the TLS of the door, no task spawned: an error later in startup
    /// drops the socket with it (`crate::open_with`).
    pub(crate) async fn bind(&self, at: SocketAddr) -> Result<crate::Bound> {
        let l = tokio::net::TcpListener::bind(at).await?;
        let tls = match &self.tls {
            Some(t) => Some(icecore_wire::transport::acceptor(&t.cert, &t.key)?),
            None => None,
        };
        Ok(crate::Bound {
            at: l.local_addr()?,
            l,
            tls,
        })
    }

    /// Listens on what `bind` bound, and says where.
    pub(crate) fn listen(self: &Arc<Self>, b: crate::Bound) -> SocketAddr {
        let crate::Bound { l, at, tls } = b;
        tracing::info!("gateway's HTTP door listening on {at}");
        // writers idle past `writer_idle` let go of their arenas
        let door = Arc::downgrade(self);
        let every = self.writer_idle / 2;
        tokio::spawn(async move {
            while let Some(door) = door.upgrade() {
                door.park_idle();
                drop(door);
                tokio::time::sleep(every.max(Duration::from_millis(10))).await;
            }
        });
        let door = self.clone();
        tokio::spawn(async move {
            // (past the limit a connection waits to be accepted, and holds nothing here)
            while let Ok(permit) = door.conns.clone().acquire_owned().await {
                let s = crate::frames::accepted(&l).await;
                let _ = s.set_nodelay(true);
                let s = icecore_node::stalled::Stalled::new(s, door.write_timeout);
                let (door, tls) = (door.clone(), tls.clone());
                tokio::spawn(async move {
                    let cut = crate::conn::Cut::default();
                    let svc = hyper::service::service_fn({
                        let cut = cut.clone();
                        move |mut req: Request<Incoming>| {
                            req.extensions_mut().insert(cut.clone());
                            let door = door.clone();
                            async move { Ok::<_, Infallible>(door.handle(req).await) }
                        }
                    });
                    let mut http = hyper::server::conn::http1::Builder::new();
                    // (a client that never sends its request does not keep the task)
                    http.timer(TokioTimer::new())
                        .header_read_timeout(Duration::from_secs(10));
                    let served = match tls {
                        None => cut.or(http.serve_connection(TokioIo::new(s), svc)).await,
                        Some(tls) => {
                            let hello = tokio::time::timeout(Duration::from_secs(5), tls.accept(s));
                            let Ok(Ok(s)) = hello.await else { return };
                            cut.or(http.serve_connection(TokioIo::new(s), svc)).await
                        }
                    };
                    if let Err(e) = served {
                        tracing::debug!("http connection: {e}");
                    }
                    drop(permit);
                });
            }
        });
        at
    }

    /// The tenant a request's bearer token names: every token of the config is compared,
    /// each to its end; a token that is none of them and is shaped as a key is its tenant's
    /// if the nodes take the key now (`Keys`: asked again every `KEY_TTL`). 401: no tenant's.
    /// 503: a key, and no node to say whether it is good.
    pub(crate) async fn tenant(&self, req: &Request<Incoming>) -> Result<Arc<Tenant>, Refusal> {
        let given = req.headers().get(AUTHORIZATION);
        let bearer = given.and_then(|g| g.to_str().ok()?.strip_prefix("Bearer "));
        self.tenant_of(bearer, "Authorization: Bearer").await
    }

    /// The tenant of `token`, as `tenant` says, metered the request (every product's: each
    /// request is found its tenant once); `header`: where a request carries it.
    async fn tenant_of(&self, token: Option<&str>, header: &str) -> Result<Arc<Tenant>, Refusal> {
        let t = self.token_tenant(token, header).await?;
        t.meter(Use::Requests, 1);
        Ok(t)
    }

    async fn token_tenant(
        &self,
        token: Option<&str>,
        header: &str,
    ) -> Result<Arc<Tenant>, Refusal> {
        let unknown = || {
            refuse(
                StatusCode::UNAUTHORIZED,
                format!("a tenant's token: {header}"),
            )
        };
        let Some(token) = token else {
            return unknown();
        };
        let mut found = None;
        for t in &self.tenants {
            if constant_time_eq(token.as_bytes(), t.cfg.token.as_bytes()) {
                found = Some(t.clone());
            }
        }
        if let Some(t) = found {
            return Ok(t);
        }
        match self.shared.admit.key(token).await {
            Ok(Some((cfg, held))) => {
                let (tails, _) = self.places(&cfg.prefixes[0]);
                Ok(Arc::new(Tenant {
                    cfg,
                    held,
                    key: Some(Key::Token(token.into())),
                    expires_s: None,
                    tails,
                }))
            }
            Ok(None) => unknown(),
            Err(e) => refuse(StatusCode::SERVICE_UNAVAILABLE, format!("{e:#}")),
        }
    }

    /// The origin of a page `cors_origins` allows, from the request's `Origin`.
    pub(crate) fn origin(&self, req: &Request<Incoming>) -> Option<HeaderValue> {
        let o = req.headers().get(header::ORIGIN)?;
        crate::share::allowed(&self.cors_origins, o.to_str().ok()?).then(|| o.clone())
    }

    async fn handle(self: Arc<Self>, req: Request<Incoming>) -> Response<Body> {
        let origin = self.origin(&req);
        let mut r = match self.serve(req).await {
            Ok(r) => r,
            Err(Refusal(status, body)) => json(status, body),
        };
        // (a page of an allowed origin reads the answer; any other page's browser does not;
        // and a cache keyed by the path alone gives no origin another's answer)
        let h = r.headers_mut();
        if !self.cors_origins.is_empty() {
            h.insert(header::VARY, HeaderValue::from_static("origin"));
        }
        // (`*` is said as `*`: a page's origin given back is one a browser would send
        // credentials to)
        if let Some(o) = origin {
            let any = self.cors_origins.iter().any(|o| o == "*");
            let o = if any {
                HeaderValue::from_static("*")
            } else {
                o
            };
            h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, o);
        }
        r
    }

    /// A browser's preflight: 204 for a page of an allowed origin (the request it asks about
    /// still needs its token or share), with no token; 403 for any other.
    fn preflight(&self, req: &Request<Incoming>) -> Result<Response<Body>, Refusal> {
        if self.origin(req).is_none() {
            return refuse(
                StatusCode::FORBIDDEN,
                "no page of that origin calls this door",
            );
        }
        let mut r = Response::new(Full::new(Bytes::new()).boxed());
        *r.status_mut() = StatusCode::NO_CONTENT;
        let h = r.headers_mut();
        let allow = |v: &'static str| HeaderValue::from_static(v);
        h.insert(
            header::ACCESS_CONTROL_ALLOW_METHODS,
            allow("GET, HEAD, POST, PUT, DELETE"),
        );
        // (and the Durable Streams protocol's: `durable`)
        h.insert(
            header::ACCESS_CONTROL_ALLOW_HEADERS,
            allow(
                "authorization, content-type, idempotency-key, last-event-id, icecore-share, \
                 icecore-owner-epoch, icecore-expect-seq, icecore-time-us, if-none-match, \
                 producer-id, producer-epoch, producer-seq, stream-closed, stream-seq, \
                 stream-ttl, stream-expires-at, stream-forked-from, stream-fork-offset, \
                 stream-fork-sub-offset",
            ),
        );
        h.insert(header::ACCESS_CONTROL_MAX_AGE, allow("600"));
        Ok(r)
    }

    /// The reader a share link stands for (`share::verify`), metered the request: the tenant it is metered to,
    /// reading exactly its stream, on a read, a tail or a digest of that stream and nothing else. 401:
    /// not a share this gateway gave, or expired; 403: another request or another stream.
    async fn shared(&self, route: &Route, share: &str) -> Result<Arc<Tenant>, Refusal> {
        let now_s = icecore_client::now_ms() / 1000;
        let secret = self.share_secret.as_deref().unwrap_or_default();
        let claims = (!secret.is_empty()).then(|| crate::share::verify(secret, share, now_s));
        let Some(Some(claims)) = claims else {
            return refuse(
                StatusCode::UNAUTHORIZED,
                "not a share link this gateway gave, or expired",
            );
        };
        // (an AG-UI thread's stream is under its tenant's first prefix, as a link names it)
        let thread;
        let stream = match route {
            Route::Read(stream) | Route::Tail(stream) | Route::Digest(stream) => stream,
            Route::AguiTail(t, input) => {
                thread = crate::agui::stream(&claims.t, t, *input);
                &thread
            }
            _ => {
                return refuse(StatusCode::FORBIDDEN, SHARE_ONLY_READS);
            }
        };
        // (exactly its stream: not one its name is a prefix of)
        if *stream != claims.s {
            return refuse(StatusCode::FORBIDDEN, format!("forbidden: {stream}"));
        }
        // a link a key gave reads while the nodes say the key is taken and reads its stream;
        // and the key is its tenant's (signed by this door, it is: checked all the same)
        let revoked = "the key that gave this link is revoked, or reads it no more";
        if claims
            .k
            .as_ref()
            .is_some_and(|k| claims.t != format!("{}/", k.t))
        {
            return refuse(StatusCode::UNAUTHORIZED, revoked);
        }
        let key = claims.k.map(Key::Link);
        if let Some(k) = &key {
            match self.taken(k).await {
                Ok(Some((cfg, _))) if cfg.reads(stream) => {}
                Ok(_) => return refuse(StatusCode::UNAUTHORIZED, revoked),
                Err(e) => return refuse(StatusCode::SERVICE_UNAVAILABLE, format!("{e:#}")),
            }
        }
        let (_, links) = self.places(&claims.t);
        let held = self.shared.admit.held(&claims.t, None);
        let cfg = TokenConfig {
            token: String::new(),
            prefixes: vec![claims.s],
            read: true,
            write: false,
            append_bytes_per_s: None,
        };
        let t = Arc::new(Tenant {
            cfg,
            held,
            key,
            expires_s: Some(claims.e),
            tails: links,
        });
        t.meter(Use::Requests, 1);
        Ok(t)
    }

    /// What the nodes say a key opens now: a token's, or a link's key by name.
    async fn taken(&self, k: &Key) -> anyhow::Result<Option<Grant>> {
        let admit = &self.shared.admit;
        match k {
            Key::Token(token) => admit.key(token).await,
            Key::Link(k) => match k.digest() {
                Some(d) => admit.key_of(&k.t, &k.k, d).await,
                None => Ok(None),
            },
        }
    }

    /// Whether `tenant` reads on: asked before every read and wait of a live one (a tail, an
    /// export, a Durable Streams SSE response or long poll, and `read_as`'s readers: an A2A
    /// stream). Its key revoked (the nodes are asked every `KEY_TTL`) or its share link
    /// expired: 401. No node to say whether the key is taken: 503, as at the door. Either
    /// way it ends, and its client is told why.
    pub(crate) async fn still(&self, tenant: &Tenant) -> Result<(), Refusal> {
        if (tenant.expires_s).is_some_and(|e| icecore_client::now_ms() / 1000 >= e) {
            return refuse(StatusCode::UNAUTHORIZED, "the share link expired");
        }
        match &tenant.key {
            Some(k) => match self.taken(k).await {
                Ok(Some(_)) => Ok(()),
                Ok(None) => refuse(StatusCode::UNAUTHORIZED, "the key is not taken"),
                Err(e) => refuse(
                    StatusCode::SERVICE_UNAVAILABLE,
                    format!("no node said whether the key is taken: {e:#}"),
                ),
            },
            None => Ok(()),
        }
    }

    async fn serve(self: &Arc<Self>, req: Request<Incoming>) -> Result<Response<Body>, Refusal> {
        match (req.method(), req.uri().path()) {
            (&Method::GET, "/health") => {
                return Ok(json(StatusCode::OK, serde_json::json!({ "ok": true })));
            }
            (&Method::GET, "/ui") => {
                let mut r = Response::new(Full::new(Bytes::from_static(UI.as_bytes())).boxed());
                let h = r.headers_mut();
                h.insert(
                    CONTENT_TYPE,
                    HeaderValue::from_static("text/html; charset=utf-8"),
                );
                let csp = HeaderValue::from_str(&UI_CSP).expect("a header");
                h.insert(header::CONTENT_SECURITY_POLICY, csp);
                h.insert(
                    header::REFERRER_POLICY,
                    HeaderValue::from_static("no-referrer"),
                );
                h.insert(
                    header::X_CONTENT_TYPE_OPTIONS,
                    HeaderValue::from_static("nosniff"),
                );
                return Ok(r);
            }
            (&Method::OPTIONS, _) => return self.preflight(&req),
            _ => {}
        }
        // the products' own layouts, in order
        let mut req = req;
        for a in &self.adapters {
            match a.take(self, req) {
                Ok(answer) => return answer.await,
                Err(r) => req = r,
            }
        }
        let Some(route) = route(req.method(), req.uri().path()) else {
            return refuse(StatusCode::NOT_FOUND, "no such request");
        };
        let Some(mut q) = params(req.uri().query().unwrap_or("")) else {
            return refuse(StatusCode::BAD_REQUEST, "the query does not decode");
        };
        // (a share in `Icecore-Share`, where a client can set a header; `?share=` for an
        // `EventSource`, which cannot)
        if let Some(share) = req
            .headers()
            .get("icecore-share")
            .and_then(|v| v.to_str().ok())
        {
            q.entry("share".into()).or_insert_with(|| share.into());
        }
        let held = match q.get("share") {
            Some(share) => self.shared(&route, share).await?,
            None => self.tenant(&req).await?,
        };
        let tenant = &*held;
        match route {
            Route::Append(stream) => {
                scoped(tenant.cfg.writes(&stream), &stream)?;
                self.append(tenant, &stream, req).await
            }
            Route::Claim(stream) => Ok(json(StatusCode::OK, self.claim_as(tenant, &stream).await?)),
            Route::AguiPost(thread, input) => {
                crate::agui::post(self, tenant, &thread, input, req).await
            }
            Route::Fork(from) => self.fork(tenant, &from, req).await,
            Route::Checkpoint(stream) => self.control_event(tenant, &stream, req, true).await,
            Route::Handoff(stream) => self.control_event(tenant, &stream, req, false).await,
            Route::Position(ref stream) | Route::Commit(ref stream) => {
                // a reader's own place: what its key reads it commits
                scoped(tenant.cfg.reads(stream), stream)?;
                let named = |g: &&String| !g.is_empty() && g.len() <= MAX_NAME && !g.contains('\0');
                let Some(group) = q.get("group").filter(named) else {
                    let why = format!(
                        "a position is a group's: ?group= of 1 to {MAX_NAME} bytes, no NUL"
                    );
                    return refuse(StatusCode::BAD_REQUEST, why);
                };
                let unknown = |e: icecore_client::Error| {
                    refuse(StatusCode::SERVICE_UNAVAILABLE, format!("{e:#}"))
                };
                if matches!(route, Route::Commit(_)) {
                    let len = content_length(&req)?;
                    if len > MAX_CURSOR_BYTES {
                        return refuse(StatusCode::PAYLOAD_TOO_LARGE, "not a position: too long");
                    }
                    // (a commit is a record on every node of the stream: it counts as a claim does)
                    self.admit(tenant, stream, CLAIM_BYTES).await?;
                    let (body, _room) = self.body(req, len, 0).await?;
                    let token = std::str::from_utf8(&body).unwrap_or("\0");
                    let cursor = parse_cursor(token, stream)
                        .or_else(|why| refuse(StatusCode::BAD_REQUEST, why))?;
                    // a position names only writer logs the stream has, as a node checks a key's
                    // commit (the door commits under the nodes' token: an earlier change)
                    if !cursor.is_empty() {
                        let end = match self.client.end(stream).await {
                            Ok(end) => end,
                            Err(e) => return unknown(e),
                        };
                        let has = end.keys().map(|l| (l.writer.clone(), l.epoch)).collect();
                        let wire = cursor_to_wire(&cursor, stream);
                        if let Err(why) = icecore_node::node::names_its_writers(stream, &wire, &has)
                        {
                            return refuse(StatusCode::BAD_REQUEST, format!("{why:#}"));
                        }
                    }
                    // (`?rewind=true`: the group back to this position on purpose, its next
                    // generation; else a commit, at the generation its nodes have now, read
                    // first: another door's rewind is this door's to follow, and a commit
                    // behind the group's moves nothing, the Resume model's rule A)
                    let committed = match q.get("rewind").map(|r| r.as_str()) {
                        Some("true") => self.client.rewind(group, stream, &cursor).await,
                        Some(_) => {
                            return refuse(StatusCode::BAD_REQUEST, "?rewind= is true or absent");
                        }
                        None => match self.client.position(group, stream).await {
                            Ok(_) => self.client.commit(group, stream, &cursor).await,
                            Err(e) => Err(e),
                        },
                    };
                    return match committed {
                        Ok(()) => Ok(json(
                            StatusCode::OK,
                            serde_json::json!({ "committed": true }),
                        )),
                        Err(e) => unknown(e),
                    };
                }
                let (at, _, generation) = match self.client.position(group, stream).await {
                    Ok(p) => p,
                    Err(e) => return unknown(e),
                };
                // (none committed: the stream's start, the empty position)
                let at = at.map(|w| cursor_from_wire(w, stream));
                let cursor = match at.filter(|c| !c.is_empty()) {
                    None => String::new(),
                    Some(c) => cursor_token(&c, stream),
                };
                Ok(json(
                    StatusCode::OK,
                    serde_json::json!({ "cursor": cursor, "generation": generation }),
                ))
            }
            Route::Share(stream) => {
                scoped(tenant.cfg.reads(&stream), &stream)?;
                let Some(secret) = &self.share_secret else {
                    return refuse(
                        StatusCode::NOT_FOUND,
                        "this gateway gives no share links: it has no share_secret",
                    );
                };
                let most = crate::share::MOST_TTL_S;
                let ttl = q.get("ttl_s").map_or(Some(3600), |t| t.parse().ok());
                let Some(ttl) = ttl.filter(|t| (1..=most).contains(t)) else {
                    return refuse(StatusCode::BAD_REQUEST, format!("ttl_s is 1 to {most}"));
                };
                let claims = crate::share::Claims {
                    t: tenant.cfg.prefixes[0].clone(),
                    e: icecore_client::now_ms() / 1000 + ttl,
                    s: stream,
                    // (a key's link dies with the key: `shared` asks about it, by name)
                    k: match &tenant.key {
                        Some(Key::Token(token)) => crate::share::KeyOf::of_token(token),
                        _ => None,
                    },
                };
                let share = crate::share::sign(secret, &claims);
                Ok(json(
                    StatusCode::OK,
                    serde_json::json!({ "share": share, "expires_s": claims.e }),
                ))
            }
            Route::Delete(stream) => {
                scoped(tenant.cfg.writes(&stream), &stream)?;
                // (its writer's arena is of the deleted stream: the next append starts anew)
                self.writers.lock().remove(&stream);
                match self.client.delete(&stream).await {
                    Ok(epoch) => Ok(json(
                        StatusCode::OK,
                        serde_json::json!({ "deleted_below": epoch }),
                    )),
                    Err(e) => refuse(StatusCode::SERVICE_UNAVAILABLE, format!("{e:#}")),
                }
            }
            // (an owner's read holds its owner and names its claim: an owner's, as the nodes
            // take a fetch of an owner log)
            Route::Read(stream) if req.headers().contains_key("icecore-owner-epoch") => {
                scoped(tenant.cfg.writes(&stream), &stream)?;
                let number = |v: Option<&str>| v.map(str::parse::<u64>).transpose();
                let epoch = req.headers().get("icecore-owner-epoch");
                let epoch = number(epoch.and_then(|v| v.to_str().ok()));
                if q.contains_key("from_time") {
                    return refuse(
                        StatusCode::BAD_REQUEST,
                        "an owner reads from a sequence number (from), not a from_time",
                    );
                }
                let from = number(q.get("from").map(String::as_str));
                let (Ok(Some(epoch)), Ok(from)) = (epoch, from) else {
                    return refuse(
                        StatusCode::BAD_REQUEST,
                        "Icecore-Owner-Epoch and from are numbers",
                    );
                };
                let max = q.get("max_bytes").and_then(|m| m.parse().ok());
                let max = max.unwrap_or(READ_BYTES).clamp(1, MAX_READ_BYTES);
                let read = self.owned_read(&stream, epoch, from.unwrap_or(0), max);
                let (page, bytes) = read.await?;
                tenant.meter(Use::ReadBytes, bytes);
                Ok(json(StatusCode::OK, page))
            }
            Route::Read(stream) => {
                // (the scope first: a seek is a read of the stream)
                scoped(tenant.cfg.reads(&stream), &stream)?;
                let from = asked(q.get("cursor"), q.get("from_time"))?;
                let from = self.seek(tenant, &stream, from).await?;
                let max = q.get("max_bytes").and_then(|m| m.parse().ok());
                let (events, cursor) =
                    (self.read_as(tenant, &stream, &from, max.unwrap_or(READ_BYTES))).await?;
                let mut r = json(StatusCode::OK, page(&events, &cursor));
                // (a link's read is kept by no cache: it would outlive the link)
                if q.contains_key("share") {
                    let h = r.headers_mut();
                    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
                }
                Ok(r)
            }
            Route::Digest(stream) => {
                let mut r = json(StatusCode::OK, self.digest_as(tenant, &stream).await?);
                // (a link's digest is kept by no cache: it would outlive the link)
                if q.contains_key("share") {
                    let h = r.headers_mut();
                    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
                }
                Ok(r)
            }
            Route::Export(stream) => {
                scoped(tenant.cfg.reads(&stream), &stream)?;
                let format = q.get("format").map(String::as_str);
                let Some(format) = crate::export::Format::parse(format) else {
                    return refuse(StatusCode::BAD_REQUEST, "format is jsonl or calls");
                };
                let at = |name: &str, or: u64| q.get(name).map_or(Some(or), |v| v.parse().ok());
                let (Some(from_ms), Some(to_ms)) = (at("from_ms", 0), at("to_ms", u64::MAX)) else {
                    return refuse(
                        StatusCode::BAD_REQUEST,
                        "from_ms and to_ms are milliseconds",
                    );
                };
                let consumer = self.reader(&stream, q.get("cursor").map_or("", String::as_str))?;
                // (to where the stream ends now: it ends however fast a writer appends; and a
                // cluster that cannot say is a status, not a body cut short)
                let end = match self.client.end(&stream).await {
                    Ok(end) => end,
                    Err(e) => return refuse(StatusCode::BAD_GATEWAY, format!("{e:#}")),
                };
                let x = Exporting {
                    end,
                    tenant: held.clone(),
                    door: self.clone(),
                    consumer,
                    calls: (format == crate::export::Format::Calls).then(Default::default),
                    window: (from_ms.saturating_mul(1000), to_ms.saturating_mul(1000)),
                    ended: false,
                    _permit: self.tail_place(tenant)?,
                };
                let frames = futures_util::StreamExt::map(x.chunks(), |rows| {
                    Ok::<_, Infallible>(Frame::data(Bytes::from(rows)))
                });
                let mut r = Response::new(BodyExt::boxed(StreamBody::new(frames)));
                let h = r.headers_mut();
                h.insert(CONTENT_TYPE, "application/jsonl".parse().expect("a header"));
                Ok(r)
            }
            Route::Tail(stream) => {
                // a client that reconnects says where it was in a header
                scoped(tenant.cfg.reads(&stream), &stream)?;
                let last = req
                    .headers()
                    .get("last-event-id")
                    .and_then(|v| v.to_str().ok());
                // (what it asked is checked, then its place taken, then it seeks: an
                // EventSource reconnects to the URL it opened, its time too, and its last
                // message's id is where it was)
                let from = asked(q.get("cursor"), q.get("from_time"))?;
                let permit = self.tail_place(tenant)?;
                let from = match last {
                    Some(id) => id.to_string(),
                    None => self.seek(tenant, &stream, from).await?,
                };
                self.tail(&held, stream, &from, permit, None)
            }
            Route::AguiTail(thread, input) => {
                let last = req.headers().get("last-event-id");
                let last = last.and_then(|v| v.to_str().ok());
                let Some(at) = crate::agui::from(last, q.get("offset").map(String::as_str)) else {
                    return refuse(
                        StatusCode::BAD_REQUEST,
                        "offset and Last-Event-ID are offsets",
                    );
                };
                // (a link's thread is its stream: `shared` checked it is this one)
                let prefix = &tenant.cfg.prefixes[0];
                let stream = match q.contains_key("share") {
                    true => prefix.clone(),
                    false => crate::agui::stream(prefix, &thread, input),
                };
                let follow = q.get("follow").is_none_or(|f| f != "0");
                let agui = crate::agui::Tail { from: at, follow };
                scoped(tenant.cfg.reads(&stream), &stream)?;
                let permit = self.tail_place(tenant)?;
                self.tail(&held, stream, "", permit, Some(agui))
            }
            Route::Usage => {
                // every record whose interval ends in [from_ms, to_ms)
                let at = |name: &str, or: u64| q.get(name).map_or(Some(or), |v| v.parse().ok());
                let (Some(from), Some(to)) = (at("from_ms", 0), at("to_ms", u64::MAX)) else {
                    return refuse(
                        StatusCode::BAD_REQUEST,
                        "from_ms and to_ms are milliseconds",
                    );
                };
                let prefix = tenant.cfg.prefixes.first().map_or("", String::as_str);
                match self.shared.admit.usage(prefix, from, to).await {
                    Some(Ok(u)) => Ok(json(StatusCode::OK, u)),
                    Some(Err(e)) => refuse(StatusCode::BAD_GATEWAY, format!("{e:#}")),
                    None => refuse(
                        StatusCode::NOT_FOUND,
                        "the usage ledger is the Enterprise gateway's (icecore-gateway)",
                    ),
                }
            }
            Route::List => {
                let after = q.get("after").map_or("", String::as_str);
                let limit = q.get("limit").and_then(|l| l.parse().ok()).unwrap_or(100);
                let page = self.list_as(tenant, q.get("prefix").cloned(), after, limit);
                Ok(json(StatusCode::OK, page.await?))
            }
        }
    }
}

/// An append's answer, `at` (where it was stored, and the event's length as a reader gets it
/// back), metered as the tenant's: `wire` is the body's bytes.
/// 409 `seq_mismatch` if an owner's append expects (`Icecore-Expect-Seq`) another sequence
/// number than the stream's next, `seq`.
fn expected(seq: u64, expect: Option<u64>) -> Result<(), Refusal> {
    match expect.filter(|&x| x != seq) {
        None => Ok(()),
        Some(x) => Err(refuse_as(
            StatusCode::CONFLICT,
            code::SEQ_MISMATCH,
            format!("the stream's next sequence number is {seq}, not {x}"),
            serde_json::json!({ "next_seq": seq }),
        )),
    }
}

fn appended(
    tenant: &Tenant,
    (at, logical): (serde_json::Value, usize),
    wire: usize,
) -> Response<Body> {
    metered(tenant, logical, wire);
    json(StatusCode::OK, at)
}

/// An append stored, metered as the tenant's: `logical` is the event's length as a reader
/// gets it back (whichever way it was sent), `wire` the body's bytes.
pub(crate) fn metered(tenant: &Tenant, logical: usize, wire: usize) {
    tenant.meter(Use::AppendedEvents, 1);
    tenant.meter(Use::AppendedBytes, logical as u64);
    tenant.meter(Use::AppendedWireBytes, wire as u64);
}

/// What a read answers with, and what a tail sends as one message: the events, and the
/// position after them.
pub(crate) fn page(events: &[Event], cursor: &str) -> serde_json::Value {
    serde_json::json!({
        "events": events.iter().map(event_json).collect::<Vec<_>>(),
        "cursor": cursor,
    })
}

#[cfg(test)]
pub(crate) mod props;

/// The door on one node over loopback, where a test needs a limit of its own (the tests of
/// the door as a tenant meets it are `tests/model.rs`).
#[cfg(test)]
pub(crate) mod model;

/// The door's owners (`Owners`) against a reference that takes the same steps: the model's
/// rules `epoch_key` and reclaim (`crates/models/src/owned.rs`, F1-5).
#[cfg(test)]
mod model_owners;
