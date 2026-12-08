use super::*;
use crate::proto::{batch_ident, encode_log_key};

/// parking_lot's API on shuttle's primitives (a poisoned lock fails the run anyway).
pub mod sync {
    pub use shuttle::sync::MutexGuard;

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

fn owner() -> LogId {
    LogId {
        stream: "s".into(),
        writer: crate::proto::OWNER.into(),
        epoch: 1,
    }
}

/// An owner log's four batches, logged once: each run loads a store of them afresh.
fn logged() -> (tempfile::TempDir, icecore_storage::Log) {
    let dir = tempfile::tempdir().unwrap();
    let mut c = icecore_storage::Config::new(dir.path());
    c.spares = 0;
    let mut log = icecore_storage::Log::open(c).unwrap();
    for seq in 0..4 {
        let b = Batch::encode(&owner(), seq, &[(1, b"e")]).unwrap();
        let m = Meta {
            key: encode_log_key(&owner()),
            first_seq: seq,
            count: 1,
            tag: batch_ident(&b),
            time_ms: 0,
            accept_ms: 0,
        };
        log.append(&[(m, &b[..])]).unwrap();
    }
    (dir, log)
}

fn run(reader: &Reader, cut: bool) {
    let s = Arc::new(Store::load(reader.clone()).unwrap());
    let owner = owner();
    // the copy as the node keeps it: a checkpoint it took, at 2
    let copy: Arc<Mutex<Option<u64>>> = Arc::default();
    let retention = {
        let s = s.clone();
        shuttle::thread::spawn(move || match cut {
            false => s.trim_stream("s", Some(0), None, 0),
            true => s.cut("s", |_, _| true),
        })
    };
    let own = {
        let (s, copy, owner) = (s.clone(), copy.clone(), owner.clone());
        shuttle::thread::spawn(move || {
            let took = s.pin(&owner, 2).then_some(2);
            *copy.lock() = took;
            s.keep("s", took);
        })
    };
    retention.join().unwrap();
    own.join().unwrap();
    if let Some(k) = *copy.lock() {
        let first = s.ids(&owner, 0, 1).unwrap().first().map(|x| x.0);
        assert!(
            first.is_some_and(|f| f <= k),
            "took {k}, holds from {first:?}"
        );
    }
}

fn iterations() -> usize {
    std::env::var("SHUTTLE_ITERATIONS").map_or(1000, |n| n.parse().unwrap())
}

/// Why: a node that took a checkpoint retention then took hands a claim one it cannot read
/// (the model's `MC_owned_checkpoint_trimmed_first`, inside one node: retention read the
/// bound before the owner's request pinned it). Against its own retention and the node's
/// cut, random and PCT schedules.
#[test]
fn a_checkpoint_the_node_took_is_one_it_holds() {
    use shuttle::scheduler::{PctScheduler, RandomScheduler};
    // (the store's steps take more stack than shuttle's default 60 KiB)
    let config = || {
        let mut c = shuttle::Config::new();
        c.stack_size = 4 << 20;
        c
    };
    let (_dir, log) = logged();
    for cut in [false, true] {
        let r = log.reader();
        let random = RandomScheduler::new(iterations());
        shuttle::Runner::new(random, config()).run(move || run(&r, cut));
        let r = log.reader();
        let pct = PctScheduler::new(3, iterations());
        shuttle::Runner::new(pct, config()).run(move || run(&r, cut));
    }
}
