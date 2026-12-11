//! A panic on a node (features/panic.feature): on a core thread the process aborts, in a
//! request's task the request fails alone. The panics are the node's `test-util` faults
//! (`icecore_node::panics::fault`), named in its environment at its start.

use super::*;

#[when(
    regex = r#"^node (\d+) is restarted to panic (?:on its WAL thread at its next write|in a read of stream "([\w/-]+)")$"#
)]
async fn restarted_to_panic(w: &mut Mesh, i: usize, stream: String) {
    let at = match stream.as_str() {
        "" => "wal".to_string(),
        s => format!("read {s}"),
    };
    w.kill(i);
    w.panic_at.insert(i, at);
    w.start(i);
    w.wait_ready(i).await;
}

#[then(regex = r"^node (\d+) aborts within (\d+) seconds$")]
async fn aborts(w: &mut Mesh, i: usize, secs: u64) {
    use std::os::unix::process::ExitStatusExt;
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let st = w.procs.lock().unwrap()[i]
            .as_mut()
            .unwrap()
            .try_wait()
            .unwrap();
        if let Some(st) = st {
            let log = w.node_log(i);
            assert_eq!(st.signal(), Some(libc::SIGABRT), "{st:?}: {log}");
            assert!(log.contains("a test's fault at wal"), "{log}");
            assert!(
                log.contains("aborting, to recover at the next start"),
                "{log}"
            );
            w.procs.lock().unwrap()[i] = None;
            w.panic_at.remove(&i);
            return;
        }
        assert!(Instant::now() < deadline, "node {i} still runs");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[then(regex = r#"^a read of stream "([\w/-]+)" from node (\d+) fails, and node \d+ still runs$"#)]
async fn read_fails_alone(w: &mut Mesh, stream: String, i: usize) {
    let read = Control::Read {
        stream: stream.clone(),
        from_time_us: 0,
        limit: 10,
    };
    let client = w.client();
    let answered = tokio::time::timeout(Duration::from_secs(5), client.control(i, &read));
    assert!(
        !matches!(answered.await, Ok(Ok(_))),
        "the read was answered"
    );
    let log = w.node_log(i);
    assert!(
        log.contains(&format!("a test's fault at read {stream}")),
        "{log}"
    );
    let st = w.procs.lock().unwrap()[i]
        .as_mut()
        .unwrap()
        .try_wait()
        .unwrap();
    assert!(st.is_none(), "node {i} exited: {st:?}: {log}");
}
