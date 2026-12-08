//! The object-store layer of the uploader (`tier.rs`) and the archive (`archive.rs`): a store
//! opened by its URL, its calls each with its owner's deadline, and the envelope and log-run
//! codecs of their objects.

use crate::proto::{Batch, LogId};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures::future::{BoxFuture, Shared};
use futures::{FutureExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;

/// The store's calls in flight at once, in two lanes (nestor's, audit §7.1): a cursor's GET of
/// a cold chunk (`Uploader::read_cold`) in `FOREGROUND`, and every other call (a pass's puts,
/// lists and reads, compaction, the archive's destinations, the export) in `BACKGROUND`, so a
/// busy pass never holds up the GET of a chunk whose pack is known. (A read that must look its
/// pack up again, `adopt`, waits for the pass and its lane as before.)
/// Limitation: one pair a process, fixed; per store, or set in the config, if a profile asks. A
/// destination's pass makes one call at a time, so a hung store holds one `BACKGROUND` permit
/// until its deadline: 32 hung at once would fail the healthy ones' calls too.
pub static FOREGROUND: Semaphore = Semaphore::const_new(64);
pub static BACKGROUND: Semaphore = Semaphore::const_new(32);

/// `f` within `lane`'s room, given up at `deadline`, the wait for room counted: a store that
/// hangs fails each call queued behind it at its own deadline.
pub async fn bounded<T>(
    lane: &Semaphore,
    deadline: Duration,
    f: impl Future<Output = object_store::Result<T>>,
) -> object_store::Result<T> {
    let call = async {
        let _room = lane.acquire().await.expect("a lane is never closed");
        f.await
    };
    tokio::time::timeout(deadline, call)
        .await
        .unwrap_or_else(|_| Err(crate::tier::lost()))
}

/// The node's background uploads' byte rate (audit §7.2; `ObjectStoreConfig`'s
/// `upload_bytes_per_sec` and `upload_burst_bytes`): every PUT of the sync loop, compaction and
/// the export waits its turn (`Bucket::put_object`), so a large backlog cannot take the disk's
/// reads and the network from ingest. The limit is lifted while the disk write gate is closed
/// (`lifted`, the pass's: s3stream's `burst()`), as a tier stream's disk then drains only by
/// uploading.
pub struct Uploads {
    limit: crate::node::Limiter,
    /// Where its clock counts from.
    since: std::time::Instant,
    pub lifted: std::sync::atomic::AtomicBool,
    /// Counted since the node started: how long PUTs waited, and the bytes they put.
    pub waited_ns: std::sync::atomic::AtomicU64,
    pub bytes: std::sync::atomic::AtomicU64,
}

impl Uploads {
    /// None: no limit (`bytes_per_s` none).
    pub fn new(bytes_per_s: Option<u64>, burst: u64) -> Option<Arc<Uploads>> {
        Some(Arc::new(Uploads {
            limit: crate::node::Limiter::with(bytes_per_s?, burst),
            since: crate::clock::now(),
            lifted: Default::default(),
            waited_ns: Default::default(),
            bytes: Default::default(),
        }))
    }

    /// A PUT of `bytes`, once its turn comes (at once while `lifted`).
    pub async fn admit(&self, bytes: u64) {
        use std::sync::atomic::Ordering::Relaxed;
        self.bytes.fetch_add(bytes, Relaxed);
        if self.lifted.load(Relaxed) {
            return;
        }
        let now = crate::clock::elapsed(self.since).as_nanos() as u64;
        let wait = self.limit.admit(bytes, now).unwrap_or(0);
        if wait > 0 {
            self.waited_ns.fetch_add(wait, Relaxed);
            tokio::time::sleep(Duration::from_nanos(wait)).await;
        }
    }

    /// Its series (the design notes).
    pub fn metrics(&self, out: &mut String) {
        use std::sync::atomic::Ordering::Relaxed;
        let waited = self.waited_ns.load(Relaxed) as f64 / 1e9;
        let (bytes, lifted) = (self.bytes.load(Relaxed), self.lifted.load(Relaxed) as u8);
        out.push_str(&format!(
            "# TYPE icecore_upload_waited_seconds_total counter\n\
             icecore_upload_waited_seconds_total {waited}\n\
             # TYPE icecore_upload_bytes_total counter\n\
             icecore_upload_bytes_total {bytes}\n\
             # TYPE icecore_upload_limit_lifted gauge\n\
             icecore_upload_limit_lifted {lifted}\n"
        ));
    }
}

/// Concurrent fetches of one key made one (nestor's `Inflight`, audit §7.1; `model_inflight`):
/// a caller that asks while its key's fetch runs waits for that fetch, and every caller gets its
/// answer, an error alike. A fetch every caller gave up on is dropped; once one answers, the
/// next caller fetches again.
pub struct Inflight<K, T: Clone> {
    /// Each key's fetch, and the next fetch's id.
    fetches: parking_lot::Mutex<(u64, HashMap<K, Fetch<T>>)>,
}

/// A fetch: its id, how many callers wait for it, and it.
type Fetch<T> = (u64, usize, Shared<BoxFuture<'static, T>>);

impl<K, T: Clone> Default for Inflight<K, T> {
    fn default() -> Self {
        Inflight {
            fetches: Default::default(),
        }
    }
}

impl<K: Hash + Eq + Clone, T: Clone + Send + Sync + 'static> Inflight<K, T> {
    /// The answer of `key`'s fetch running, or of `fetch()` if none is.
    pub async fn get<F>(&self, key: K, fetch: impl FnOnce() -> F) -> T
    where
        F: Future<Output = T> + Send + 'static,
    {
        let (id, f) = {
            let mut m = self.fetches.lock();
            let (next, all) = &mut *m;
            let e = all.entry(key.clone()).or_insert_with(|| {
                *next += 1;
                (*next, 0, fetch().boxed().shared())
            });
            e.1 += 1;
            (e.0, e.2.clone())
        };
        // (dropped when the caller has its answer or gives up)
        struct Waiter<'a, K: Hash + Eq, T: Clone> {
            of: &'a Inflight<K, T>,
            key: &'a K,
            id: u64,
            answered: bool,
        }
        impl<K: Hash + Eq, T: Clone> Drop for Waiter<'_, K, T> {
            fn drop(&mut self) {
                let mut m = self.of.fetches.lock();
                if let Some(e) = m.1.get_mut(self.key).filter(|e| e.0 == self.id) {
                    e.1 -= 1;
                    if self.answered || e.1 == 0 {
                        m.1.remove(self.key);
                    }
                }
            }
        }
        let mut w = Waiter {
            of: self,
            key: &key,
            id,
            answered: false,
        };
        let got = f.await;
        w.answered = true;
        got
    }

    /// The keys being fetched.
    #[cfg(test)]
    fn keys(&self) -> usize {
        self.fetches.lock().1.len()
    }
}

/// The object store at `url` (`object_store::parse_url_opts`) and the prefix within it, with
/// `options` over the `AWS_*` variables of the environment.
pub fn open_store(
    url: &str,
    options: &BTreeMap<String, String>,
) -> Result<(Arc<dyn ObjectStore>, Path)> {
    // (an https store's TLS is rustls on ring, as the node's own: results/packs.md)
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    let parsed: reqwest::Url = url
        .parse()
        .with_context(|| format!("object store: {url}"))?;
    // the environment's credentials and region, as the SDKs read them
    let env = std::env::vars().filter(|(k, _)| k.starts_with("AWS_"));
    let env = env.map(|(k, v)| (k.to_ascii_lowercase(), v));
    let (store, prefix) = object_store::parse_url_opts(&parsed, env.chain(options.clone()))
        .with_context(|| format!("object store: {url}"))?;
    // a file store answers a PUT once the object and its directories are on disk, as a
    // remote one does (a node drops its batches on that answer: "Ack means durable");
    // `parse_url_opts` makes one that syncs nothing
    let store: Arc<dyn ObjectStore> = match parsed.scheme() {
        "file" => Arc::new(object_store::local::LocalFileSystem::new().with_fsync(true)),
        _ => store.into(),
    };
    Ok((store, prefix))
}

/// A store, and its calls each given up at the owner's deadline (and a test's faults): the
/// uploader's and an archive destination's (`archive::Dest`).
#[allow(async_fn_in_trait)] // (implemented in this workspace only: no caller needs its bounds)
pub trait Bucket: Sync {
    fn store(&self) -> &Arc<dyn ObjectStore>;

    /// One call to the store (`what`: "GET", "PUT"...), given up at the deadline.
    fn call<T: Send>(
        &self,
        what: &str,
        f: impl Future<Output = object_store::Result<T>> + Send,
    ) -> impl Future<Output = object_store::Result<T>> + Send;

    /// The node's upload limit its PUTs wait for (`Uploads`); None: none.
    fn uploads(&self) -> Option<&Uploads> {
        None
    }

    /// The object at `path`, whole; None: the store holds none. Nothing larger than `max`
    /// bytes is read into memory.
    async fn get_object(&self, path: &Path, max: u64) -> Result<Option<(ObjectMeta, Bytes)>> {
        let got = match self.call("GET", self.store().get(path)).await {
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            got => got?,
        };
        let size = got.meta.size;
        ensure!(
            size <= max,
            "{path}: {size} bytes, over the {max} it can be"
        );
        let meta = got.meta.clone();
        Ok(Some((meta, self.call("GET", got.bytes()).await?)))
    }

    /// A PUT, once its turn comes under the node's upload limit (`Uploads`).
    async fn put_object(
        &self,
        path: &Path,
        bytes: Bytes,
        mode: PutMode,
    ) -> object_store::Result<()> {
        if let Some(u) = self.uploads() {
            u.admit(bytes.len() as u64).await;
        }
        self.put_now(path, bytes, mode).await
    }

    /// A PUT now, past the upload limit: one whose turn came (`Packer::put_pack`), or one too
    /// small to wait behind a backlog (a heartbeat, the control plane's state).
    async fn put_now(&self, path: &Path, bytes: Bytes, mode: PutMode) -> object_store::Result<()> {
        let opts = PutOptions {
            mode,
            ..Default::default()
        };
        let put = self.store().put_opts(path, bytes.into(), opts);
        self.call("PUT", put).await.map(|_| ())
    }

    /// Removes the object at `path`; one already gone is gone.
    async fn delete_object(&self, path: &Path) -> Result<()> {
        match self.call("DELETE", self.store().delete(path)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    /// All the store holds under `dir`. The deadline is a page's, not the listing's: a
    /// store that holds much is listed as long as each page comes.
    async fn list_objects(&self, dir: &Path) -> object_store::Result<Vec<ObjectMeta>> {
        let (mut pages, mut all) = (self.store().list(Some(dir)), vec![]);
        while let Some(m) = self.call("LIST", pages.try_next()).await? {
            all.push(m);
        }
        Ok(all)
    }
}

/// An object: its magic, its format's version, its body, then a CRC-32C of all before it.
pub fn seal(magic: &[u8; 4], version: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(body.len() + 9);
    out.extend_from_slice(magic);
    out.push(version);
    out.extend_from_slice(body);
    let crc = crc32c::crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

/// The body of the object `b` is, or why it is none: damaged, another kind, another version.
pub fn unseal<'a>(magic: &[u8; 4], version: u8, b: &'a [u8]) -> Result<&'a [u8]> {
    ensure!(b.len() >= 9, "an object of {} bytes", b.len());
    let (body, crc) = b.split_at(b.len() - 4);
    ensure!(
        crc32c::crc32c(body) == u32::from_le_bytes(crc.try_into()?),
        "checksum mismatch"
    );
    ensure!(&body[..4] == magic, "not the object its name says");
    ensure!(
        body[4] == version,
        "version {}: this node reads {version}",
        body[4]
    );
    Ok(&body[5..])
}

pub fn take<'a>(c: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (a, rest) = c.split_at_checked(n).context("truncated")?;
    *c = rest;
    Ok(a)
}
pub fn take_u64(c: &mut &[u8]) -> Result<u64> {
    Ok(u64::from_le_bytes(take(c, 8)?.try_into()?))
}
fn take_name(c: &mut &[u8]) -> Result<String> {
    let len = u16::from_le_bytes(take(c, 2)?.try_into()?);
    Ok(std::str::from_utf8(take(c, len as usize)?)?.to_string())
}

/// The log an object says it is of: its stream's and writer's names, and its epoch.
pub fn take_log(c: &mut &[u8]) -> Result<LogId> {
    Ok(LogId {
        stream: take_name(c)?,
        writer: take_name(c)?,
        epoch: take_u64(c)?,
    })
}

/// Each batch with its length (`take_batches` reads them).
pub fn put_batches(out: &mut Vec<u8>, batches: &[Bytes]) {
    for b in batches {
        out.extend_from_slice(&(b.len() as u32).to_le_bytes());
        out.extend_from_slice(b);
    }
}

/// Batches, each with its sequences.
pub type Batches = Vec<(std::ops::Range<u64>, Bytes)>;

/// The rest of `c`, a slice of `whole`, as batches of `log` from sequence `from` on, each
/// parsed (its own CRC) and following the one before without a gap: each with its
/// sequences, and where the last ends.
pub fn take_batches(
    c: &mut &[u8],
    whole: &Bytes,
    log: &LogId,
    from: u64,
) -> Result<(Batches, u64)> {
    let (mut at, mut batches) = (from, vec![]);
    while !c.is_empty() {
        let len = u32::from_le_bytes(take(c, 4)?.try_into()?);
        let batch = Batch::parse(whole.slice_ref(take(c, len as usize)?))?;
        ensure!(
            batch.id.log == *log && batch.id.first_seq == at,
            "a batch of {:?} at {at}",
            batch.id
        );
        let end = batch.end_seq();
        batches.push((at..end, batch.bytes));
        at = end;
    }
    Ok((batches, at))
}

/// The envelope: what `seal` wrote is what `unseal` reads, and nothing else is.
#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: every object of the uploader and the archive is in this envelope, read by
        /// another node from a store that may hand back anything. Its body comes back, an
        /// empty one too, and a byte flipped or cut, another kind or another version is
        /// refused.
        #[test]
        fn an_envelope_round_trips_and_damage_is_refused(body in prop::collection::vec(any::<u8>(), 0..40), version: u8) {
            let sealed = seal(b"TEST", version, &body);
            prop_assert_eq!(unseal(b"TEST", version, &sealed).unwrap(), &body[..]);
            prop_assert!(unseal(b"TSET", version, &sealed).is_err());
            prop_assert!(unseal(b"TEST", version.wrapping_add(1), &sealed).is_err());
            for i in 0..sealed.len() {
                let mut d = sealed.clone();
                d[i] ^= 0x41;
                prop_assert!(unseal(b"TEST", version, &d).is_err(), "byte {} flipped", i);
                prop_assert!(unseal(b"TEST", version, &sealed[..i]).is_err(), "cut at {}", i);
            }
        }
    }
    /// Why (an earlier change's review): a call waits for room in its lane within its deadline, not before
    /// it: with every permit held by calls to a store that hangs, a cursor's read fails at its
    /// deadline (and says try again) instead of waiting out the calls ahead of it.
    #[tokio::test]
    async fn a_call_that_finds_no_room_fails_at_its_deadline() {
        let full = Semaphore::new(0);
        let call = bounded(&full, Duration::from_millis(50), async { Ok(()) });
        let r = tokio::time::timeout(Duration::from_secs(5), call).await;
        assert!(r.expect("waited past its deadline for room").is_err());
    }

    /// A store's calls as is, with an upload limit or none.
    struct Plain(Arc<dyn ObjectStore>, Option<Arc<Uploads>>);

    impl Bucket for Plain {
        fn store(&self) -> &Arc<dyn ObjectStore> {
            &self.0
        }
        async fn call<T: Send>(
            &self,
            _: &str,
            f: impl Future<Output = object_store::Result<T>> + Send,
        ) -> object_store::Result<T> {
            f.await
        }
    }

    struct Limited(Plain);

    impl Bucket for Limited {
        fn store(&self) -> &Arc<dyn ObjectStore> {
            &self.0.0
        }
        async fn call<T: Send>(
            &self,
            _: &str,
            f: impl Future<Output = object_store::Result<T>> + Send,
        ) -> object_store::Result<T> {
            f.await
        }
        fn uploads(&self) -> Option<&Uploads> {
            self.0.1.as_deref()
        }
    }

    /// Why (audit §7.2): a store's PUT waits its turn under the node's upload limit, the wait
    /// counted for `/metrics`; a store with none (a destination's listing, a tenant's store
    /// read cold) puts at once.
    #[tokio::test]
    async fn a_put_waits_its_turn_under_the_upload_limit_and_one_with_none_goes_at_once() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let path = Path::from("x");
        let bytes = Bytes::from(vec![0; 500]);
        let plain = Plain(store.clone(), None);
        let t = crate::clock::now();
        for _ in 0..3 {
            (plain.put_object(&path, bytes.clone(), PutMode::Overwrite))
                .await
                .unwrap();
        }
        assert!(crate::clock::elapsed(t) < Duration::from_millis(200));
        let u = Uploads::new(Some(2_000), 0).unwrap();
        let limited = Limited(Plain(store, Some(u.clone())));
        let t = crate::clock::now();
        for _ in 0..2 {
            (limited.put_object(&path, bytes.clone(), PutMode::Overwrite))
                .await
                .unwrap();
        }
        // (the first paid for at the rate: the second waits a quarter second)
        assert!(crate::clock::elapsed(t) >= Duration::from_millis(200));
        use std::sync::atomic::Ordering::Relaxed;
        assert!(u.waited_ns.load(Relaxed) >= 200_000_000);
        assert_eq!(u.bytes.load(Relaxed), 1_000);
        // (and `/metrics` says it in seconds: a quarter, not nanoseconds)
        let mut m = String::new();
        u.metrics(&mut m);
        let waited: f64 = (m.lines())
            .find_map(|l| l.strip_prefix("icecore_upload_waited_seconds_total "))
            .unwrap()
            .parse()
            .unwrap();
        assert!((0.2..1.0).contains(&waited), "{m}");
        assert!(m.contains("icecore_upload_bytes_total 1000\n"), "{m}");
    }

    /// Why: a file store answers a PUT from the page cache unless told to sync, and the
    /// node drops its batches on that answer: after a power loss the name holds nothing.
    /// The node's file store syncs the object and its directories before it answers, as a
    /// remote store does ("Ack means durable"; review finding 1a).
    #[test]
    fn a_file_store_syncs_what_it_answers_for() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("file://{}", dir.path().display());
        let (store, _) = open_store(&url, &BTreeMap::new()).unwrap();
        assert!(format!("{store:?}").contains("fsync: true"));
    }

    /// Why: the uploader and the archive open their stores by one function, from a URL an
    /// operator wrote: the prefix after the bucket is where the objects go (two clusters
    /// share a bucket by it), and a URL that names no store stops the node at its start.
    #[tokio::test]
    async fn a_store_is_opened_by_its_url_with_its_prefix() {
        let none = BTreeMap::new();
        let (store, prefix) = open_store("memory:///cluster-a/packs", &none).unwrap();
        assert_eq!(prefix.as_ref(), "cluster-a/packs");
        let name = prefix.clone().join("x");
        store
            .put(&name, Bytes::from_static(b"object").into())
            .await
            .unwrap();
        assert_eq!(
            store.get(&name).await.unwrap().bytes().await.unwrap(),
            "object"
        );
        let options = BTreeMap::from([("aws_region".to_string(), "eu-central-1".to_string())]);
        let (_, prefix) = open_store("s3://bucket/icecore/archive", &options).unwrap();
        assert_eq!(prefix.as_ref(), "icecore/archive");
        for bad in ["not a url", "gopher://x/y"] {
            let e = open_store(bad, &none).err().unwrap();
            assert!(format!("{e:#}").contains(bad), "{e:#}");
        }
    }
}

/// `Inflight` against a reference that takes the same steps (audit §7.1's coalescing): callers
/// ask for keys, fetches answer with a value or an error, callers wake or give up. After every
/// step a key has one fetch while a caller waits for it and none otherwise, the fetches made are
/// the reference's, and a caller woken has its fetch's answer, an error alike, or none yet.
#[cfg(test)]
mod model_inflight {
    use super::*;
    use futures::FutureExt;
    use futures::channel::oneshot;
    use proptest::prelude::*;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    type Got = Result<u64, String>;

    #[derive(Clone, Debug)]
    enum Op {
        /// Caller `0` asks for key `1` (if it is not waiting already), and is polled.
        Ask(u8, u8),
        /// Key `0`'s fetch answers.
        Answer(u8, Got),
        /// Caller `0` is polled (woken).
        Wake(u8),
        /// Caller `0` gives up.
        GiveUp(u8),
    }

    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            (0u8..6, 0u8..3).prop_map(|(c, k)| Op::Ask(c, k)),
            (
                0u8..3,
                prop_oneof![any::<u64>().prop_map(Ok), "[a-z]{1,4}".prop_map(Err)]
            )
                .prop_map(|(k, g)| Op::Answer(k, g)),
            (0u8..6).prop_map(Op::Wake),
            (0u8..6).prop_map(Op::GiveUp),
        ]
    }

    /// Why (an earlier change's review): a fetch that panics must not strand the callers waiting for it, nor
    /// leave its key on a fetch that panics again for every caller after (a key unreadable until
    /// a restart): each caller panics as it would have with a fetch of its own, and the next one
    /// fetches again. (It holds as written: the fetch is woken through `Shared`'s notifier, which
    /// wakes every caller, and the last caller's `Waiter` drops the key.)
    #[test]
    fn a_fetch_that_panics_wakes_every_caller_and_leaves_no_key() {
        use std::panic::{AssertUnwindSafe, catch_unwind};
        use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
        struct Woke(AtomicBool);
        impl futures::task::ArcWake for Woke {
            fn wake_by_ref(w: &Arc<Self>) {
                w.0.store(true, SeqCst);
            }
        }
        let inflight = Inflight::<u8, u64>::default();
        let (tx, rx) = oneshot::channel::<()>();
        let mut a = Box::pin(inflight.get(0, || async move {
            let _ = rx.await;
            panic!("the store's client panicked")
        }));
        let mut b = Box::pin(inflight.get(0, || async { 0 }));
        let woke = Arc::new(Woke(AtomicBool::new(false)));
        let wb = futures::task::waker(woke.clone());
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        assert!(a.as_mut().poll(&mut cx).is_pending());
        assert!(b.as_mut().poll(&mut Context::from_waker(&wb)).is_pending());
        tx.send(()).unwrap();
        assert!(catch_unwind(AssertUnwindSafe(|| a.as_mut().poll(&mut cx))).is_err());
        drop(a);
        assert!(woke.0.load(SeqCst), "the other caller was left waiting");
        assert!(catch_unwind(AssertUnwindSafe(|| b.as_mut().poll(&mut cx))).is_err());
        drop(b);
        assert_eq!(inflight.keys(), 0);
        let mut c = Box::pin(inflight.get(0, || async { 7 }));
        assert_eq!(c.as_mut().poll(&mut cx), Poll::Ready(7));
    }

    proptest! {
        #[test]
        fn one_fetch_a_key_and_every_waiter_gets_its_answer(ops in prop::collection::vec(op(), 1..80)) {
            let inflight = Inflight::<u8, Got>::default();
            let mut cx = Context::from_waker(futures::task::noop_waker_ref());
            // the code's side: each key's last fetch's sender until it answers, the callers
            let made = std::cell::Cell::new(0);
            let mut senders: HashMap<u8, oneshot::Sender<Got>> = HashMap::new();
            let mut callers: HashMap<u8, Pin<Box<dyn Future<Output = Got> + '_>>> = HashMap::new();
            // the reference: each fetch's key, callers and answer once it has one; each
            // caller's fetch; and the fetch a key's caller joins, until it answers and a caller
            // takes its answer, or every caller gave up
            let mut fetches: Vec<(u8, Vec<u8>, Option<Got>)> = vec![];
            let mut of: HashMap<u8, usize> = HashMap::new();
            let mut joins: HashMap<u8, usize> = HashMap::new();
            for op in ops {
                let woken = match op {
                    Op::Ask(c, k) => {
                        if callers.contains_key(&c) {
                            continue;
                        }
                        let (tx, rx) = oneshot::channel();
                        callers.insert(c, Box::pin(inflight.get(k, || {
                            made.set(made.get() + 1);
                            rx.map(|r| r.unwrap_or_else(|_| Err("dropped".into())))
                        })));
                        let at = *joins.entry(k).or_insert_with(|| {
                            fetches.push((k, vec![], None));
                            senders.insert(k, tx);
                            fetches.len() - 1
                        });
                        fetches[at].1.push(c);
                        of.insert(c, at);
                        Some(c)
                    }
                    Op::Answer(k, got) => {
                        let sent = senders.remove(&k).map(|tx| tx.send(got.clone()).is_ok());
                        let running = joins.get(&k).copied().filter(|at| fetches[*at].2.is_none());
                        // (a fetch is there to answer exactly while the reference has one)
                        prop_assert_eq!(sent.unwrap_or(false), running.is_some());
                        if let Some(at) = running {
                            fetches[at].2 = Some(got);
                        }
                        None
                    }
                    Op::Wake(c) => Some(c),
                    Op::GiveUp(c) => {
                        if callers.remove(&c).is_some() {
                            let at = of[&c];
                            fetches[at].1.retain(|x| *x != c);
                            let k = fetches[at].0;
                            if fetches[at].1.is_empty() && joins.get(&k) == Some(&at) {
                                joins.remove(&k);
                            }
                        }
                        None
                    }
                };
                if let Some(f) = woken.and_then(|c| Some((c, callers.get_mut(&c)?))) {
                    let (c, at) = (f.0, of[&f.0]);
                    match (f.1.as_mut().poll(&mut cx), fetches[at].2.clone()) {
                        (Poll::Pending, None) => {}
                        (Poll::Ready(got), Some(want)) => {
                            prop_assert_eq!(got, want, "caller {}", c);
                            callers.remove(&c);
                            fetches[at].1.retain(|x| *x != c);
                            // (the first answer taken ends the fetch's turn as the key's)
                            if joins.get(&fetches[at].0) == Some(&at) {
                                joins.remove(&fetches[at].0);
                            }
                        }
                        (got, want) => prop_assert!(false, "caller {}: {:?}, not {:?}", c, got, want),
                    }
                }
                prop_assert_eq!(made.get(), fetches.len());
                // a fetch no caller waits for is dropped (its receiver with it)
                for (k, tx) in &senders {
                    prop_assert_eq!(tx.is_canceled(), !joins.contains_key(k), "key {}", k);
                }
                prop_assert_eq!(inflight.keys(), joins.len());
            }
        }
    }
}
