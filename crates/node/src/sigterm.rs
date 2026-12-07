//! The supervisor's stop, SIGTERM (the design notes, "Stopping a node"): the node drains.
//!
//! The signal is blocked in every thread (`watch`, called before the runtime starts any) and
//! taken by a thread of its own. Before the node serves (its recovery runs on the runtime's
//! thread, and nothing is in flight) the first SIGTERM ends the process at once. Once it serves
//! (`Stop::serving`), the first starts its drain (`LocalNode::drain`, the cluster's
//! `Node::drain`), and the process ends once drained, or `drain_timeout_ms` after the signal,
//! whichever is first; a second SIGTERM ends it at once. Either way it exits 0 (everything
//! acknowledged is on disk, and under write caching rests on the other copies, as after a
//! kill), or 70 if the node's storage faulted meanwhile, as at any other fault.
//!
//! Process setup, outside the formal-coverage gate (`scripts/formal-gate.py`): the drain it
//! starts is checked there (`model_drain`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

type Slot = Arc<Mutex<Option<(oneshot::Sender<()>, Duration, Arc<AtomicBool>)>>>;

/// What the SIGTERM thread starts once the node serves.
pub struct Stop(Slot);

/// Blocks SIGTERM in this thread, and so in every thread started after it, and takes the
/// signal on a thread of its own. Call it before any other thread starts.
#[allow(unsafe_code)]
pub fn watch() -> Stop {
    let set = term();
    // SAFETY: changes this thread's own signal mask to block a set built by `term`.
    let r = unsafe { libc::pthread_sigmask(libc::SIG_BLOCK, &set, std::ptr::null_mut()) };
    assert_eq!(r, 0, "SIGTERM blocked");
    let slot = Slot::default();
    let taken = slot.clone();
    let watcher = move || {
        wait(&set, None);
        let Some((drain, deadline, fatal)) = taken.lock().unwrap().take() else {
            exit("SIGTERM before the node serves: exiting", 0);
        };
        let _ = drain.send(());
        tracing::info!(
            ?deadline,
            "SIGTERM: draining (a second SIGTERM exits at once)"
        );
        let second = wait(&set, Some(crate::clock::now() + deadline));
        // (a storage fault meanwhile, which the drain no longer watches for, is one still: 70)
        let code = if fatal.load(Ordering::Acquire) { 70 } else { 0 };
        match second {
            true => exit("a second SIGTERM: exiting at once", code),
            false => exit("the drain outlived drain_timeout_ms: exiting", code),
        }
    };
    (std::thread::Builder::new().name("sigterm".into()))
        .spawn(watcher)
        .expect("the SIGTERM thread");
    Stop(slot)
}

impl Stop {
    /// The node serves: the first SIGTERM from here completes the receiver (start the drain),
    /// and the process exits `deadline` after it at the latest, 70 if the node's storage
    /// faulted (`fatal`, the WAL's) and 0 otherwise.
    pub fn serving(&self, deadline: Duration, fatal: Arc<AtomicBool>) -> oneshot::Receiver<()> {
        let (tx, rx) = oneshot::channel();
        *self.0.lock().unwrap() = Some((tx, deadline, fatal));
        rx
    }
}

#[allow(unsafe_code)]
fn term() -> libc::sigset_t {
    // SAFETY: an empty set, initialised by sigemptyset before SIGTERM is added to it.
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGTERM);
        set
    }
}

/// Waits for SIGTERM, until `until` if given: whether it came.
#[allow(unsafe_code)]
fn wait(set: &libc::sigset_t, until: Option<Instant>) -> bool {
    loop {
        let left = until.map(|u| u.saturating_duration_since(crate::clock::now()));
        let ts = left.map(|l| libc::timespec {
            tv_sec: l.as_secs() as libc::time_t,
            tv_nsec: l.subsec_nanos() as libc::c_long,
        });
        let at = ts
            .as_ref()
            .map_or(std::ptr::null(), |t| t as *const libc::timespec);
        // SAFETY: waits for a signal of `set`, which this thread blocks; `at` is null (no
        // bound) or points to `ts`, alive across the call.
        let r = unsafe { libc::sigtimedwait(set, std::ptr::null_mut(), at) };
        if r == libc::SIGTERM {
            return true;
        }
        // (EINTR, another signal's handler ran: wait on)
        if std::io::Error::last_os_error().raw_os_error() == Some(libc::EAGAIN) {
            return false;
        }
    }
}

#[allow(unsafe_code)]
fn exit(why: &str, code: i32) -> ! {
    match code {
        0 => tracing::info!("{why}"),
        _ => tracing::error!("{why}, with a storage fault: {code}"),
    }
    // SAFETY: ends the process at once, as the signal's default action would.
    unsafe { libc::_exit(code) }
}
