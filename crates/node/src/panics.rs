//! What a panic takes down (the design notes, 2.5). Release builds unwind, so a
//! panic in a request's task fails that request alone: tokio catches it. A panic on a core
//! thread, the WAL's (which commits the log) or the spares' preallocation, or in the control
//! plane's core (`icecore_cluster::consensus`, which watches for it: `abort_if`), or one that
//! finds a lock poisoned, aborts the process instead: such a node would answer reads and refuse
//! every write, half alive, where a restart recovers it whole.

/// The threads whose panic ends the process (`std::thread::Builder::name`).
const CORE: [&str; 2] = ["icecore-wal", "icecore-prealloc"];

/// Whether a panic on thread `thread` saying `message` ends the process.
pub fn is_fatal(thread: Option<&str>, message: &str) -> bool {
    thread.is_some_and(|t| CORE.contains(&t)) || message.contains("PoisonError")
}

/// Installs the hook, a binary's first step: a panic is reported as before, and a core one
/// (`is_fatal`) then aborts.
pub fn abort_on_core_panic() {
    let report = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        report(info);
        let message = info.payload_as_str().unwrap_or("");
        if is_fatal(std::thread::current().name(), message) {
            abort("a core thread panicked");
        }
    }));
}

/// Aborts once `panicked` says so: the control plane's core, a task of tokio's (no thread
/// of its own for the hook to name).
pub async fn abort_if(panicked: impl Future<Output = bool>, why: &str) {
    if panicked.await {
        abort(why);
    }
}

/// Ends the process at once (SIGABRT): no destructor runs, and nothing is acknowledged after
/// it. Its supervisor restarts it, and the start recovers the log.
pub fn abort(why: &str) -> ! {
    tracing::error!("{why}: aborting, to recover at the next start");
    eprintln!("{why}: aborting, to recover at the next start");
    std::process::abort()
}

/// A test's fault (`test-util`): a panic at `at` when the environment's `ICECORE_PANIC_AT`
/// names it (`features/panic.feature` starts a node so).
#[cfg(any(test, feature = "test-util"))]
pub fn fault(at: &str) {
    static AT: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    let named = AT.get_or_init(|| std::env::var("ICECORE_PANIC_AT").ok());
    if named.as_deref() == Some(at) {
        panic!("a test's fault at {at}");
    }
}

#[cfg(test)]
mod props {
    use super::*;

    /// Why: the WAL's and the spares' threads, and a poisoned lock wherever it is found, end
    /// the process; a request's task, any other thread, does not.
    #[test]
    fn a_core_thread_or_a_poisoned_lock_is_fatal_and_nothing_else_is() {
        assert!(is_fatal(Some("icecore-wal"), "boom"));
        assert!(is_fatal(Some("icecore-prealloc"), ""));
        let poisoned = "called `Result::unwrap()` on an `Err` value: PoisonError { .. }";
        assert!(is_fatal(Some("tokio-runtime-worker"), poisoned));
        assert!(is_fatal(None, poisoned));
        assert!(!is_fatal(Some("tokio-runtime-worker"), "boom"));
        assert!(
            !is_fatal(Some("icecore-seal"), "boom"),
            "the seal reports its own"
        );
        assert!(!is_fatal(Some("icecore-wal-2"), "boom"));
        assert!(!is_fatal(None, "boom"));
    }

    /// Why: a node whose WAL thread panicked answered reads and refused every write, half
    /// alive (failed first: no hook, the process went on). With the hook, a panic on a core
    /// thread or at a poisoned lock aborts the process (SIGABRT), and a task's panic fails the
    /// task alone; so does a watched core that says it panicked (`abort_if`: its watcher is
    /// `icecore_cluster::consensus`), and the `test-util` fault the scenarios use panics where it
    /// is named and nowhere else. (Each case is this test run again as a child, the hook
    /// installed there.)
    #[test]
    fn a_core_panic_aborts_the_process_and_a_task_panic_does_not() {
        use std::os::unix::process::ExitStatusExt;
        if let Ok(case) = std::env::var("ICECORE_PANICS_CASE") {
            child(&case);
        }
        let run = |case: &str| {
            let me = std::env::current_exe().unwrap();
            let test = "panics::props::a_core_panic_aborts_the_process_and_a_task_panic_does_not";
            let out = std::process::Command::new(me)
                .args([test, "--exact", "--nocapture", "--test-threads=1"])
                .env("ICECORE_PANICS_CASE", case)
                .env("ICECORE_PANIC_AT", "wal")
                .env("RUST_BACKTRACE", "0")
                .output()
                .unwrap();
            (
                out.status,
                String::from_utf8_lossy(&out.stderr).into_owned(),
            )
        };
        for case in ["core", "poison", "watched", "fault"] {
            let (st, err) = run(case);
            assert_eq!(st.signal(), Some(libc::SIGABRT), "{case}: {st:?} {err}");
            assert!(err.contains("aborting, to recover"), "{case}: {err}");
        }
        let (st, err) = run("task");
        assert!(st.success(), "a task's panic: {st:?} {err}");
    }

    /// A case of the test above, in the child: exits 0 if the process outlived the panic.
    fn child(case: &str) -> ! {
        abort_on_core_panic();
        match case {
            "core" => {
                let t = std::thread::Builder::new().name("icecore-wal".into());
                let _ = t.spawn(|| panic!("a test's fault")).unwrap().join();
            }
            "poison" => {
                let m = std::sync::Arc::new(std::sync::Mutex::new(()));
                let held = m.clone();
                let _ = std::thread::spawn(move || {
                    let _g = held.lock().unwrap();
                    panic!("a test's fault, the lock held")
                })
                .join();
                drop(m.lock().unwrap());
            }
            "watched" => {
                let rt = tokio::runtime::Runtime::new().unwrap();
                rt.block_on(abort_if(async { false }, "a core that stopped"));
                rt.block_on(abort_if(async { true }, "a test's watched core"));
            }
            "fault" => {
                fault("read s");
                let t = std::thread::Builder::new().name("icecore-wal".into());
                let _ = t.spawn(|| fault("wal")).unwrap().join();
            }
            _ => {
                let rt = tokio::runtime::Runtime::new().unwrap();
                let task = rt.spawn(async { panic!("a test's fault") });
                assert!(rt.block_on(task).unwrap_err().is_panic());
            }
        }
        std::process::exit(0)
    }
}
