//! Owned streams (features/owned.feature): agents that take a session's stream over through
//! the Rust SDK (`Client::own`), over the nodes' TCP door.

use super::*;
use icecore_client::owned::Owner;
use icecore_wire::proto::Refused;
use std::collections::{BTreeMap, HashMap};

/// The owners a scenario's agents hold, by agent, and the events acknowledged of each stream
/// at their sequence numbers.
#[derive(Default)]
pub struct Owned {
    owners: HashMap<String, Owner>,
    acked: HashMap<String, BTreeMap<u64, Vec<u8>>>,
    sent: u64,
    /// Each stream's latest checkpoint acknowledged: its sequence number and state (F1-4).
    ckpts: HashMap<String, (u64, serde_json::Value)>,
    /// The one node of its stream a list kept, the others moved, and the two it moved it to
    ///.
    kept: Option<usize>,
    moved_to: Vec<usize>,
}

impl std::fmt::Debug for Owned {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} owners, {} sent", self.owners.len(), self.sent)
    }
}

#[when(regex = r#"^agent "(\w+)" takes stream "([\w/-]+)" over$"#)]
async fn takes_over(w: &mut Mesh, agent: String, stream: String) {
    let o = sdk(w).own(&stream).await;
    let o = o.unwrap_or_else(|e| panic!("{agent} taking {stream} over: {e:#}"));
    w.owned.owners.insert(agent, o);
}

/// `op` on agent's owner of `stream`; once more after it claims the stream again if the node
/// that ran its owner restarted or is down (`Error::reclaim`: nothing was stored), as an agent
/// does.
async fn reclaiming<T>(
    w: &mut Mesh,
    agent: &str,
    stream: &str,
    op: impl AsyncFn(&mut Owner) -> icecore_client::Result<T>,
) -> icecore_client::Result<T> {
    let o = w.owned.owners.get_mut(agent).expect("an owner");
    match op(o).await {
        Err(e) if e.reclaim() => {
            let o = sdk(w).own(stream).await?;
            let o = w
                .owned
                .owners
                .entry(agent.into())
                .insert_entry(o)
                .into_mut();
            op(o).await
        }
        r => r,
    }
}

#[when(regex = r#"^agent "(\w+)" appends (\d+) events to stream "([\w/-]+)"$"#)]
async fn appends(w: &mut Mesh, agent: String, n: u64, stream: String) {
    for _ in 0..n {
        w.owned.sent += 1;
        let p = format!("{agent}-{}", w.owned.sent).into_bytes();
        let seq = reclaiming(w, &agent, &stream, async |o| {
            o.append(&[(clock(), &p)]).await
        })
        .await;
        let seq = seq.unwrap_or_else(|e| panic!("{agent} appending to {stream}: {e:#}"));
        let acked = w.owned.acked.entry(stream.clone()).or_default();
        assert_eq!(
            seq,
            acked.len() as u64,
            "{agent}'s event numbered past a gap"
        );
        assert!(acked.insert(seq, p).is_none(), "sequence {seq} given twice");
    }
}

#[when(regex = r#"^agent "(\w+)" writes a checkpoint to stream "([\w/-]+)"$"#)]
async fn writes_checkpoint(w: &mut Mesh, agent: String, stream: String) {
    w.owned.sent += 1;
    let state = serde_json::json!({ "agent": agent, "step": w.owned.sent });
    let ckpt = async |o: &mut Owner| o.checkpoint(clock(), state.clone()).await;
    let seq = reclaiming(w, &agent, &stream, ckpt).await;
    let seq = seq.unwrap_or_else(|e| panic!("{agent}'s checkpoint of {stream}: {e:#}"));
    let e = icecore_client::owned::ControlEvent::Checkpoint {
        state: state.clone(),
    };
    let acked = w.owned.acked.entry(stream.clone()).or_default();
    assert_eq!(seq, acked.len() as u64, "{agent}'s checkpoint past a gap");
    acked.insert(seq, e.encode());
    w.owned.ckpts.insert(stream, (seq, state));
}

#[when(regex = r#"^agent "(\w+)" hands stream "([\w/-]+)" off to "([\w-]+)", noting "([^"]*)"$"#)]
async fn hands_off(w: &mut Mesh, agent: String, stream: String, to: String, note: String) {
    let handoff = async |o: &mut Owner| o.handoff(clock(), &to, &note).await;
    let seq = reclaiming(w, &agent, &stream, handoff).await;
    let seq = seq.unwrap_or_else(|e| panic!("{agent}'s handoff of {stream}: {e:#}"));
    let e = icecore_client::owned::ControlEvent::Handoff {
        from: w.owned.owners[&agent].epoch(),
        to: to.clone(),
        note: note.clone(),
    };
    let acked = w.owned.acked.entry(stream).or_default();
    assert_eq!(seq, acked.len() as u64, "{agent}'s handoff past a gap");
    acked.insert(seq, e.encode());
}

#[then(
    regex = r#"^agent "(\w+)" is handed stream "([\w/-]+)"'s checkpoint, and reads every acknowledged event from it on$"#
)]
async fn handed_checkpoint(w: &mut Mesh, agent: String, stream: String) {
    let (k, state) = w.owned.ckpts[&stream].clone();
    let got = reclaiming(w, &agent, &stream, async |o| o.read_checkpoint().await).await;
    let o = &w.owned.owners[&agent];
    let got = got.unwrap_or_else(|e| panic!("{agent} reading {stream}'s checkpoint: {e:#}"));
    assert_eq!(got, Some((k, state)), "{agent}'s checkpoint of {stream}");
    let read = o.read(k, u32::MAX).await;
    let read: BTreeMap<u64, Vec<u8>> = (read.unwrap_or_else(|e| panic!("{e:#}")).into_iter())
        .map(|(s, p)| (s, p.to_vec()))
        .collect();
    let mut want = w.owned.acked[&stream].clone();
    let want = want.split_off(&k);
    assert_eq!(read, want, "{agent}'s log of {stream} from its checkpoint");
}

#[then(
    regex = r#"^after (\d+) more seconds every node up still holds stream "([\w/-]+)" from its checkpoint on$"#
)]
async fn kept_from_checkpoint(w: &mut Mesh, secs: u64, stream: String) {
    tokio::time::sleep(Duration::from_secs(secs)).await;
    let k = w.owned.ckpts[&stream].0;
    let running: Vec<bool> = (w.procs.lock().unwrap().iter())
        .map(|p| p.is_some())
        .collect();
    for i in (0..w.n).filter(|&i| running[i]) {
        let ends = Control::Ends {
            stream: stream.clone(),
        };
        let trimmed = match w.client().control(i, &ends).await {
            Ok(ControlResp::Ends { ends, .. }) => {
                (ends.iter()).filter(|e| e.0 == OWNER).map(|e| e.2).max()
            }
            r => panic!("node {i}: {r:?}"),
        };
        assert!(
            trimmed.is_some_and(|t| t <= k),
            "node {i}: {stream} trimmed to {trimmed:?}, past its checkpoint at {k}"
        );
    }
}

#[then(
    regex = r#"^agent "(\w+)" is told stream "([\w/-]+)"'s last word is agent "(\w+)"'s handoff to "([\w-]+)", noting "([^"]*)"$"#
)]
async fn told_handoff(
    w: &mut Mesh,
    agent: String,
    stream: String,
    from: String,
    to: String,
    note: String,
) {
    let (o, epoch) = (&w.owned.owners[&agent], w.owned.owners[&from].epoch());
    let got = o.last_handoff().await;
    let got = got.unwrap_or_else(|e| panic!("{agent} reading {stream}'s last word: {e:#}"));
    let seq = w.owned.acked[&stream].len() as u64 - 1;
    assert_eq!(
        got,
        Some((seq, epoch, to, note)),
        "{agent}'s last word of {stream}"
    );
}

#[then(
    regex = r#"^within (\d+) seconds a reader of every node reads agent "(\w+)"'s handoff to "([\w-]+)" as stream "([\w/-]+)"'s last event, typed as a handoff$"#
)]
async fn reader_reads_handoff(w: &mut Mesh, secs: u64, from: String, to: String, stream: String) {
    let epoch = w.owned.owners[&from].epoch();
    let deadline = Instant::now() + Duration::from_secs(secs);
    for i in 0..w.n {
        loop {
            let got = read_node(w, i, &stream).await;
            let last = got
                .last_key_value()
                .map(|(_, p)| icecore_client::owned::ControlEvent::parse(p));
            if let Some(Some(icecore_client::owned::ControlEvent::Handoff { from, to: t, .. })) =
                &last
            {
                assert_eq!((*from, t), (epoch, &to), "node {i}'s handoff");
                break;
            }
            assert!(Instant::now() < deadline, "node {i} reads {last:?} last");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

#[when(regex = r#"^agent "(\w+)" appends (\d+) events of (\d+) KiB to stream "([\w/-]+)"$"#)]
async fn appends_sized(w: &mut Mesh, agent: String, n: u64, kib: usize, stream: String) {
    // (16 an append: one batch of them)
    let mut left = n;
    while left > 0 {
        let k = left.min(16);
        let events: Vec<Vec<u8>> = (0..k)
            .map(|_| {
                w.owned.sent += 1;
                let mut p = format!("{agent}-{}-", w.owned.sent).into_bytes();
                p.resize(kib << 10, b'.');
                p
            })
            .collect();
        let batch: Vec<(u64, &[u8])> = events.iter().map(|p| (clock(), &p[..])).collect();
        let seq = reclaiming(w, &agent, &stream, async |o| o.append(&batch).await).await;
        let seq = seq.unwrap_or_else(|e| panic!("{agent} appending to {stream}: {e:#}"));
        let acked = w.owned.acked.entry(stream.clone()).or_default();
        assert_eq!(
            seq,
            acked.len() as u64,
            "{agent}'s events numbered past a gap"
        );
        for (i, p) in events.into_iter().enumerate() {
            acked.insert(seq + i as u64, p);
        }
        left -= k;
    }
}

#[then(
    regex = r#"^agent "(\w+)"'s next append to stream "([\w/-]+)" is refused, as (another owner took over|the stream is deleted)$"#
)]
async fn refused(w: &mut Mesh, agent: String, stream: String, why: String) {
    let o = w.owned.owners.get_mut(&agent).expect("an owner");
    let e = o.append(&[(clock(), b"late")]).await.unwrap_err();
    let r = e.downcast_ref::<Refused>().copied();
    match why.as_str() {
        "another owner took over" => assert!(matches!(r, Some(Refused::Fenced(_))), "{e:#}"),
        _ => {
            assert!(matches!(r, Some(Refused::Deleted(_))), "{e:#}");
            w.owned.acked.remove(&stream);
        }
    }
}

#[then(
    regex = r#"^agent "(\w+)" reads every acknowledged event of stream "([\w/-]+)" at its number, (\d+) of them$"#
)]
async fn reads(w: &mut Mesh, agent: String, stream: String, n: u64) {
    let read = reclaiming(w, &agent, &stream, async |o| o.read(0, u32::MAX).await).await;
    let o = &w.owned.owners[&agent];
    let got: BTreeMap<u64, Vec<u8>> = (read.unwrap().into_iter())
        .map(|(s, p)| (s, p.to_vec()))
        .collect();
    let want = w.owned.acked.get(&stream).cloned().unwrap_or_default();
    assert_eq!(want.len() as u64, n, "acknowledged");
    assert_eq!(got, want, "{agent}'s log of {stream}");
    assert_eq!(o.len(), n, "{agent}'s next sequence number");
}

#[then(
    regex = r#"^within (\d+) seconds retention has taken the first (\d+) events of stream "([\w/-]+)" from every node( up)?$"#
)]
async fn retention_took(w: &mut Mesh, secs: u64, n: u64, stream: String, up: String) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    let running: Vec<bool> = w
        .procs
        .lock()
        .unwrap()
        .iter()
        .map(|p| p.is_some())
        .collect();
    for i in (0..w.n).filter(|&i| up.is_empty() || running[i]) {
        loop {
            let ends = Control::Ends {
                stream: stream.clone(),
            };
            let trimmed = match w.client().control(i, &ends).await {
                Ok(ControlResp::Ends { ends, .. }) => {
                    (ends.iter()).filter(|e| e.0 == OWNER).map(|e| e.2).max()
                }
                _ => None,
            };
            if trimmed.is_some_and(|t| t >= n) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "node {i}: {stream} trimmed to {trimmed:?}"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

/// The tenant's SDK, which knows the gateway and nothing else.
fn tenant_sdk(w: &Mesh, tenant: &str) -> icecore_client::Client {
    let frames = format!("tcp://127.0.0.1:{}", w.gateway_port);
    icecore_client::Client::connect(&[frames], &format!("tok-{tenant}")).unwrap()
}

#[then(
    regex = r#"^the tenant "(\w+)" taking stream "([\w/-]+)" over is refused, as the gateway serves no owned stream, and no node took a promise$"#
)]
async fn tenant_refused_own(w: &mut Mesh, tenant: String, stream: String) {
    let e = tenant_sdk(w, &tenant).own(&stream).await.err();
    let e = format!("{:#}", e.expect("refused"));
    assert!(e.contains("forbidden") && e.contains("owned"), "{e}");
    // (the nodes' own owner, at the lowest epoch: a node that took the tenant's promise would
    // fence it, and its takeover fail)
    let o = Owner::takeover(sdk(w).mesh().clone(), &stream, 1).await;
    o.unwrap_or_else(|e| panic!("a node took the tenant's promise: {e:#}"));
}

#[then(
    regex = r#"^agent "(\w+)" taking stream "([\w/-]+)" over is refused, as its class's retention cuts it another way$"#
)]
async fn refused_own_class(w: &mut Mesh, agent: String, stream: String) {
    let e = sdk(w).own(&stream).await.err();
    let e = format!(
        "{:#}",
        e.unwrap_or_else(|| panic!("{agent} took {stream} over"))
    );
    assert!(e.contains("forbidden") && e.contains("owned"), "{e}");
}

/// `icecore-node owner <stream> --json` against the cluster, and what it printed in words.
fn owner_command(w: &Mesh, stream: &str) -> (serde_json::Value, String) {
    let run = |json: bool| {
        let mut c = Command::new(node_bin());
        c.args(["owner", stream, "--cluster"])
            .arg(w.root().join("cluster.json"));
        if json {
            c.arg("--json");
        }
        let out = c.output().unwrap();
        let said = String::from_utf8_lossy(&out.stdout).to_string();
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{said}{err}");
        said
    };
    let report = serde_json::from_str(&run(true)).expect("the command's JSON");
    (report, run(false))
}

#[then(
    regex = r#"^the operator's owner command shows every node of stream "([\w/-]+)" fenced at agent "(\w+)", holding (\d+) events in runs of agent "(\w+)" from (\d+) and agent "(\w+)" from (\d+)$"#
)]
#[allow(clippy::too_many_arguments)]
async fn owner_shows(
    w: &mut Mesh,
    stream: String,
    holder: String,
    held: u64,
    a: String,
    from_a: u64,
    b: String,
    from_b: u64,
) {
    let epoch = |agent: &str| w.owned.owners[agent].epoch();
    let runs = serde_json::json!([
        { "epoch": epoch(&a), "first_seq": from_a },
        { "epoch": epoch(&b), "first_seq": from_b },
    ]);
    // (an owner's batch is acknowledged on a majority: the third node holds it a moment later)
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let (report, words) = owner_command(w, &stream);
        let nodes = report["nodes"].as_array().expect("a node a copy");
        let alike = |n: &serde_json::Value| {
            n["fence"] == epoch(&holder) && n["held"] == held && n["runs"] == runs
        };
        if nodes.len() == w.n && nodes.iter().all(alike) {
            assert_eq!(report["stream"], stream.as_str());
            assert!(nodes.iter().all(|n| n["deleted"] == false), "{report}");
            let line = format!("fence {}, {held} events", epoch(&holder));
            assert_eq!(words.matches(&line).count(), w.n, "{words}");
            return;
        }
        assert!(Instant::now() < deadline, "{report}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Every node holds the stream fenced at the agent's epoch and nothing of its log: a promise
/// taken, no batch.
#[then(
    regex = r#"^the operator's owner command shows every node of stream "([\w/-]+)" fenced at agent "(\w+)", holding nothing$"#
)]
async fn owner_fenced(w: &mut Mesh, stream: String, holder: String) {
    let epoch = w.owned.owners[&holder].epoch();
    let (report, _) = owner_command(w, &stream);
    let nodes = report["nodes"].as_array().expect("a node a copy");
    assert_eq!(nodes.len(), w.n, "{report}");
    for n in nodes {
        assert!(n["fence"] == epoch && n["held"] == 0, "{report}");
    }
}

#[then(
    regex = r#"^the operator's owner command shows stream "([\w/-]+)" deleted on nodes (\d+) and (\d+), and that node (\d+) did not answer$"#
)]
async fn owner_shows_deleted(w: &mut Mesh, stream: String, a: usize, b: usize, down: usize) {
    let (report, words) = owner_command(w, &stream);
    let nodes = report["nodes"].as_array().expect("a node a copy");
    for i in [a, b] {
        assert_eq!(nodes[i]["node"], i, "{report}");
        assert_eq!(nodes[i]["deleted"], true, "{report}");
        assert!(nodes[i]["deleted_below"].as_u64() > nodes[i]["fence"].as_u64());
        assert!(
            words.contains(&format!("node {i}: deleted below epoch")),
            "{words}"
        );
    }
    assert!(nodes[down]["error"].is_string(), "{report}");
    assert!(
        words.contains(&format!("node {down}: no answer")),
        "{words}"
    );
}

/// What a reader with its own cursor reads of the stream from node `i`: each event by its
/// sequence number (an owner log's batch is numbered as the stream is), and none twice.
async fn read_node(w: &Mesh, i: usize, stream: &str) -> BTreeMap<u64, Vec<u8>> {
    let (mut cursor, mut got) = (BTreeMap::<(String, u64), u64>::new(), BTreeMap::new());
    loop {
        let req = Control::ReadCursor {
            stream: stream.into(),
            cursor: (cursor.iter())
                .map(|((w, e), s)| (w.clone(), *e, *s))
                .collect(),
            max_bytes: 1 << 20,
            times: false,
        };
        let body = Bytes::from(serde_json::to_vec(&req).unwrap());
        let f = w.client().call(i, Kind::Control, body).await.unwrap();
        assert_eq!(
            f.kind,
            Kind::Batches,
            "{}",
            String::from_utf8_lossy(&f.body)
        );
        if f.body.is_empty() {
            return got;
        }
        let mut b = f.body.clone();
        while b.len() >= 4 {
            let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
            let x = Batch::parse(b.slice(4..4 + n)).unwrap();
            b = b.slice(4 + n..);
            for (k, e) in x.events().enumerate() {
                let seq = x.id.first_seq + k as u64;
                assert!(
                    got.insert(seq, e.payload.to_vec()).is_none(),
                    "node {i}: seq {seq} twice"
                );
            }
            cursor.insert((x.id.log.writer.clone(), x.id.log.epoch), x.end_seq());
        }
    }
}

#[then(
    regex = r#"^within (\d+) seconds a reader of every node reads exactly the acknowledged events of stream "([\w/-]+)", (\d+) of them$"#
)]
async fn every_node_reads(w: &mut Mesh, secs: u64, stream: String, n: usize) {
    let want = w.owned.acked.get(&stream).cloned().unwrap_or_default();
    assert_eq!(want.len(), n, "acknowledged");
    let deadline = Instant::now() + Duration::from_secs(secs);
    for i in 0..w.n {
        loop {
            let got = read_node(w, i, &stream).await;
            // never an event that is not the acknowledged one at its number
            for (seq, p) in &got {
                let p = String::from_utf8_lossy(p);
                assert_eq!(
                    want.get(seq).map(|w| &w[..]),
                    Some(p.as_bytes()),
                    "node {i} reads {p:?} at {seq}"
                );
            }
            if got == want {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "node {i} reads {} of {n}",
                got.len()
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

#[when(
    regex = r#"^the operator gives every node a list that leaves out two of stream "([\w/-]+)"'s nodes$"#
)]
async fn place_without_two_of(w: &mut Mesh, stream: String) {
    // the stream's nodes as a client asks for them, the first of them kept
    let ask = Control::Nodes {
        stream: stream.clone(),
    };
    let on = match w.client().control(0, &ask).await.unwrap() {
        ControlResp::Nodes { nodes, .. } => nodes,
        r => panic!("{r:?}"),
    };
    assert_eq!(on.len(), 3, "{stream}'s nodes: {on:?}");
    let out = [on[1].id as usize, on[2].id as usize];
    let said = run_place(w, members(w, (0..w.n).filter(|i| !out.contains(i))));
    assert!(
        said.contains(&format!("with {0} of {0} nodes", w.n)),
        "{said}"
    );
    w.owned.kept = Some(on[0].id as usize);
    let was: Vec<usize> = on.iter().map(|m| m.id as usize).collect();
    let now = match w.client().control(0, &ask).await.unwrap() {
        ControlResp::Nodes { nodes, .. } => nodes,
        r => panic!("{r:?}"),
    };
    w.owned.moved_to = (now.iter().map(|m| m.id as usize))
        .filter(|i| !was.contains(i))
        .collect();
}

#[when(regex = r"^the one node of the stream that the list kept is (stopped|started)$")]
async fn kept_is(w: &mut Mesh, how: String) {
    let i = w
        .owned
        .kept
        .expect("a list that kept one node of the stream");
    match how.as_str() {
        "stopped" => w.kill(i),
        _ => {
            w.start(i);
            w.wait_ready(i).await;
        }
    }
}

#[then(
    regex = r#"^agent "(\w+)" taking stream "([\w/-]+)" over is refused, as its new nodes have not settled$"#
)]
async fn takeover_unsettled(w: &mut Mesh, agent: String, stream: String) {
    let o = sdk(w).own(&stream).await;
    assert!(
        o.is_err(),
        "{agent} took {stream} over at {:?}",
        o.map(|o| o.len())
    );
}

#[when(regex = r#"^the two nodes the list moved stream "([\w/-]+)" to settle under it$"#)]
async fn moved_to_settle(w: &mut Mesh, stream: String) {
    // (a repair pass each, as the operator's `icecore-node repair` runs it, till every peer is
    // followed: the nodes the list left out still hold the stream, and hand nothing off)
    let deadline = Instant::now() + Duration::from_secs(60);
    for i in w.owned.moved_to.clone() {
        loop {
            match w.client().control(i, &Control::Repair).await {
                Ok(ControlResp::Repair { errors, .. }) if errors.is_empty() => break,
                r => assert!(Instant::now() < deadline, "node {i} of {stream}: {r:?}"),
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
}

#[when(regex = r#"^agent "(\w+)" is done with stream "([\w/-]+)"$"#)]
async fn done_with(w: &mut Mesh, agent: String, stream: String) {
    // (its tells finished, as an agent's last append's; then nothing of it writes again)
    let o = w
        .owned
        .owners
        .remove(&agent)
        .expect("an agent that took it over");
    o.told().await;
    drop((o, stream));
}

#[when(regex = r#"^agent "(\w+)" takes stream "([\w/-]+)" over through node (\d+)$"#)]
async fn takes_over_on(w: &mut Mesh, agent: String, stream: String, node: usize) {
    let (mc, epoch) = (sdk(w).mesh().clone(), icecore_client::epoch_nanos());
    let o = Owner::takeover_on(mc, node, &stream, epoch).await;
    let o = o.unwrap_or_else(|e| panic!("{agent} taking {stream} over: {e:#}"));
    w.owned.owners.insert(agent, o);
}

/// A few milliseconds, then node `node` killed: while what runs beside it is mid-flight.
async fn kill_soon(w: &Mesh, node: usize, ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
    w.kill(node);
}

#[when(
    regex = r#"^node (\d+) is killed while agent "(\w+)" appends (\d+) events to stream "([\w/-]+)", and agent "(\w+)" claims it again and sends on$"#
)]
async fn killed_mid_append(w: &mut Mesh, node: usize, agent: String, n: u64, stream: String) {
    let mut o = w.owned.owners.remove(&agent).expect("an owner");
    let mut acked = w.owned.acked.remove(&stream).unwrap_or_default();
    let (mut killed, mut claims) = (false, 0);
    for i in 0..n {
        w.owned.sent += 1;
        let p = format!("{agent}-{}", w.owned.sent).into_bytes();
        loop {
            let at = acked.len() as u64;
            // (the kill lands mid-append, about halfway through)
            let r = match !killed && i == n / 2 {
                true => {
                    killed = true;
                    let events = [(clock(), &p[..])];
                    let append = o.append(&events);
                    tokio::join!(append, kill_soon(w, node, 1)).0
                }
                false => o.append(&[(clock(), &p)]).await,
            };
            match r {
                Ok(seq) => {
                    assert_eq!(seq, at, "{agent}'s event numbered past a gap");
                    acked.insert(seq, p);
                    break;
                }
                // the outcome not known (or its node gone): claim again through a node up, and
                // read the claim's next number: past the one expected, the event is there (no
                // one else writes the stream); else it is sent again at that number
                Err(e) => {
                    claims += 1;
                    assert!(claims < 5, "{agent} claimed {stream} {claims} times: {e:#}");
                    o = sdk(w)
                        .own(&stream)
                        .await
                        .unwrap_or_else(|e| panic!("{e:#}"));
                    if o.len() > at {
                        assert_eq!(o.len(), at + 1, "{agent}'s claim past its event");
                        let read = o.read(at, u32::MAX).await.unwrap();
                        assert_eq!(read.first().map(|e| &e.1[..]), Some(&p[..]));
                        acked.insert(at, p);
                        break;
                    }
                }
            }
        }
    }
    assert!(claims > 0, "{agent} went on through node {node} killed");
    w.owned.owners.insert(agent, o);
    w.owned.acked.insert(stream, acked);
}

#[when(
    regex = r#"^node (\d+) is killed while agent "(\w+)" takes stream "([\w/-]+)" over through it$"#
)]
async fn killed_mid_takeover(w: &mut Mesh, node: usize, agent: String, stream: String) {
    let (mc, epoch) = (sdk(w).mesh().clone(), icecore_client::epoch_nanos());
    let claim = Owner::takeover_on(mc, node, &stream, epoch);
    // (whatever it came to: the next claim holds every acknowledged event)
    let (r, _) = tokio::join!(claim, kill_soon(w, node, 5));
    if let Ok(o) = r {
        w.owned.owners.insert(agent, o);
    }
}

#[cfg(feature = "agents")]
#[when(
    regex = r#"^node (\d+) is killed while a client forks stream "([\w/-]+)" at (\d+) to stream "([\w/-]+)" through it$"#
)]
async fn killed_mid_fork(w: &mut Mesh, node: usize, from: String, at: u64, to: String) {
    let client = sdk(w);
    let epoch = icecore_client::epoch_nanos();
    let fork = icecore_client::owned::fork_on(&client, node, &from, at, &to, epoch);
    // killed once the fork holds a third of the events it copies
    let watch = async {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let mut c = client.consumer_at(&to, icecore_client::Cursor::new());
            let mut copied = 0;
            loop {
                let k = c.poll(4 << 20).await.map_or(0, |e| e.len());
                copied += k;
                if k == 0 {
                    break;
                }
            }
            if copied as u64 >= at / 3 || Instant::now() > deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        w.kill(node);
    };
    let (r, _) = tokio::join!(fork, watch);
    assert!(
        r.is_err(),
        "the fork finished before node {node} was killed"
    );
}

#[cfg(feature = "agents")]
#[when(
    regex = r#"^a client forks stream "([\w/-]+)" at (\d+) to stream "([\w/-]+)" through node (\d+)$"#
)]
async fn forks_on(w: &mut Mesh, from: String, at: u64, to: String, node: usize) {
    let epoch = icecore_client::epoch_nanos();
    let r = icecore_client::owned::fork_on(&sdk(w), node, &from, at, &to, epoch).await;
    let (o, _) = r.unwrap_or_else(|e| panic!("the fork asked again: {e:#}"));
    assert!(o.is_some_and(|o| o.len() == at + 1), "the fork asked again");
}

#[cfg(feature = "agents")]
#[then(
    regex = r#"^a reader of stream "([\w/-]+)" reads the first (\d+) events of stream "([\w/-]+)" and the fork event$"#
)]
async fn reads_whole_fork(w: &mut Mesh, to: String, at: usize, from: String) {
    let a = super::owned_http::read_owned(w, &from, at).await;
    let b = super::owned_http::read_owned(w, &to, at + 1).await;
    assert_eq!(b.len(), at + 1, "{to}'s events");
    assert!(b[..at] == a[..at], "{to}'s first {at} are not {from}'s");
    let event: serde_json::Value = serde_json::from_slice(&b[at]).unwrap();
    assert_eq!(
        event,
        serde_json::json!({"type": "fork", "from": from, "at": at})
    );
}
