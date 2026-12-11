//! The Rust SDK's agent conventions (features/agents.feature): mailboxes, request/reply,
//! sessions and checkpoints, over the nodes' TCP door.

use super::*;
use icecore_client::agent::{self, Message};

/// What a scenario sent to a mailbox and a session, the agent of the session and what it read.
#[derive(Default)]
pub struct Agents {
    sent: Vec<String>,
    reply_to: String,
    requests: usize,
    agent: Option<icecore_client::Consumer>,
    answered: Vec<String>,
    /// The HTTP SDKs' requests (features/clients.feature): each one's body, and the cursor
    /// its requester saved with it.
    bodies: std::collections::HashMap<String, String>,
    saved: std::collections::HashMap<String, String>,
}

impl std::fmt::Debug for Agents {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} sent, {} answered",
            self.sent.len(),
            self.answered.len()
        )
    }
}

/// Polls `c` until it is caught up.
async fn drain(c: &mut icecore_client::Consumer) -> Vec<Message> {
    let mut out = vec![];
    loop {
        let evs = c.poll(1 << 20).await.unwrap();
        if evs.is_empty() {
            return out;
        }
        out.extend(evs.iter().map(|e| Message::decode(&e.payload).unwrap()));
    }
}

async fn send(w: &Mesh, stream: &str, writer: &str, ms: &[Message]) {
    let mut p = sdk(w).producer(stream, writer);
    ms.iter().for_each(|m| p.message(m));
    p.sync().await.unwrap();
}

fn msg(id: &str, reply_to: &str) -> Message {
    let body = format!("body of {id}").into_bytes().into();
    Message {
        id: id.into(),
        reply_to: reply_to.into(),
        body,
    }
}

#[when(regex = r#"^(\d+) messages are sent to the mailbox of agent "([\w-]+)" of tenant "(\w+)"$"#)]
async fn to_mailbox(w: &mut Mesh, n: usize, id: String, tenant: String) {
    let from = w.agents.sent.len();
    let ms: Vec<Message> = (from..from + n)
        .map(|k| msg(&format!("m-{k}"), ""))
        .collect();
    send(
        w,
        &agent::inbox(&tenant, &id),
        &format!("sender-{from}"),
        &ms,
    )
    .await;
    w.agents.sent.extend(ms.into_iter().map(|m| m.id));
}

#[when(
    regex = r#"^agent "([\w-]+)" of tenant "(\w+)" reads its mailbox, commits and goes offline$"#
)]
async fn read_mailbox(w: &mut Mesh, id: String, tenant: String) {
    let mut c = sdk(w).mailbox(&tenant, &id).await.unwrap();
    let got: Vec<String> = drain(&mut c).await.into_iter().map(|m| m.id).collect();
    assert_eq!(got, w.agents.sent);
    c.commit().await.unwrap();
}

#[then(
    regex = r#"^agent "([\w-]+)" of tenant "(\w+)" reads its mailbox again and takes the (\d+) messages sent while it was away, in order$"#
)]
async fn read_mailbox_again(w: &mut Mesh, id: String, tenant: String, n: usize) {
    let mut c = sdk(w).mailbox(&tenant, &id).await.unwrap();
    let got: Vec<String> = drain(&mut c).await.into_iter().map(|m| m.id).collect();
    assert_eq!(got, w.agents.sent[w.agents.sent.len() - n..]);
}

#[when(
    regex = r#"^a requester sends request "([\w-]+)" to agent "([\w-]+)" of tenant "(\w+)", its reply to stream "([\w/-]+)"$"#
)]
async fn request(w: &mut Mesh, rid: String, id: String, tenant: String, reply_to: String) {
    send(
        w,
        &agent::inbox(&tenant, &id),
        "requester",
        &[msg(&rid, &reply_to)],
    )
    .await;
    w.agents.reply_to = reply_to;
}

#[when(
    regex = r#"^agent "([\w-]+)" of tenant "(\w+)" answers a request "([\w-]+)" and then every request in its mailbox$"#
)]
async fn answer_requests(w: &mut Mesh, id: String, tenant: String, earlier: String) {
    let to = w.agents.reply_to.clone();
    let answer = |m: &Message| m.reply(format!("answer to {}", m.id));
    send(w, &to, &id, &[answer(&msg(&earlier, &to))]).await;
    let mut c = sdk(w).mailbox(&tenant, &id).await.unwrap();
    for m in drain(&mut c).await {
        send(w, &m.reply_to, &id, &[answer(&m)]).await;
    }
}

#[then(regex = r#"^the requester takes the reply to "([\w-]+)" from stream "([\w/-]+)"$"#)]
async fn take_reply(w: &mut Mesh, rid: String, stream: String) {
    let mut c = sdk(w).consumer_at(&stream, Default::default());
    let r = tokio::time::timeout(Duration::from_secs(30), c.reply(&rid)).await;
    let r = r.expect("a reply within 30 s").unwrap();
    assert_eq!(
        (r.id.as_str(), &r.body[..]),
        (rid.as_str(), format!("answer to {rid}").as_bytes())
    );
}

#[when(
    regex = r#"^a client sends (\d+) requests? on the input of session "([\w-]+)" of tenant "(\w+)"$"#
)]
async fn to_session(w: &mut Mesh, n: usize, id: String, tenant: String) {
    let from = w.agents.requests;
    let ms: Vec<Message> = (from..from + n)
        .map(|k| msg(&format!("q-{k}"), ""))
        .collect();
    send(
        w,
        &agent::session(&tenant, &id).0,
        &format!("client-{from}"),
        &ms,
    )
    .await;
    w.agents.requests += n;
}

#[when(
    regex = r#"^the agent of session "([\w-]+)" of tenant "(\w+)" answers what is new(?:(, checkpoints and crashes)| and (checkpoints))?$"#
)]
async fn session_agent(
    w: &mut Mesh,
    id: String,
    tenant: String,
    crashes: String,
    checkpoints: String,
) {
    let (input, output) = agent::session(&tenant, &id);
    let store = format!("{tenant}/agents/checkpoints");
    let client = sdk(w);
    if w.agents.agent.is_none() {
        // a start: from the newest checkpoint, else the input's start
        let cursor = match client.restore(&store, &id).await.unwrap() {
            Some(cp) => {
                assert_eq!(
                    cp.state,
                    format!("answered {}", w.agents.answered.len()).as_bytes()
                );
                cp.cursor
            }
            None => Default::default(),
        };
        w.agents.agent = Some(client.consumer_at(&input, cursor));
    }
    let c = w.agents.agent.as_mut().unwrap();
    let mut out = client.producer(&output, &format!("agent-{id}"));
    for m in drain(c).await {
        out.message(&m.reply(format!("answer to {}", m.id)));
        w.agents.answered.push(m.id);
    }
    out.sync().await.unwrap();
    if !crashes.is_empty() || !checkpoints.is_empty() {
        let state = format!("answered {}", w.agents.answered.len())
            .into_bytes()
            .into();
        let cp = agent::Checkpoint {
            stream: input,
            cursor: c.cursor().clone(),
            state,
        };
        let mut p = client.producer(&store, &format!("agent-{id}"));
        p.checkpoint(&id, &cp);
        p.sync().await.unwrap();
    }
    if !crashes.is_empty() {
        w.agents.agent = None;
    }
}

fn requests(n: usize) -> Vec<String> {
    (0..n).map(|k| format!("q-{k}")).collect()
}

#[then(
    regex = r#"^the agent of session "([\w-]+)" answered each of the (\d+) requests once, in order$"#
)]
async fn answered(w: &mut Mesh, _id: String, n: usize) {
    assert_eq!(w.agents.answered, requests(n));
}

#[then(
    regex = r#"^the output of session "([\w-]+)" of tenant "(\w+)" holds an answer to each of the (\d+) requests, once and in order$"#
)]
async fn output(w: &mut Mesh, id: String, tenant: String, n: usize) {
    let mut c = sdk(w).consumer_at(&agent::session(&tenant, &id).1, Default::default());
    let got = drain(&mut c).await;
    assert_eq!(
        got.iter().map(|m| m.id.clone()).collect::<Vec<_>>(),
        requests(n)
    );
    for m in got {
        assert_eq!(&m.body[..], format!("answer to {}", m.id).as_bytes());
    }
}

// The HTTP SDKs' requesters and a Rust agent (features/clients.feature): the wire is the Rust
// SDK's, so the three interoperate.

/// The answer the Rust agent sends to request `id` of `body`.
fn answer(id: &str, body: &str) -> String {
    format!("answer to {id}: {body}")
}

#[when(
    regex = r#"^(the TypeScript SDK|the Python SDK) sends request "([\w-]+)" with body "([^"]*)" to stream "([\w/-]+)", its reply to stream "([\w/-]+)", with key "(\w+)"$"#
)]
async fn sdk_request(
    w: &mut Mesh,
    who: String,
    id: String,
    body: String,
    inbox: String,
    reply_to: String,
    key: String,
) {
    let args = [
        "request",
        inbox.as_str(),
        reply_to.as_str(),
        id.as_str(),
        body.as_str(),
    ];
    let (ok, out, err) = crate::clients::ran(crate::clients::client(w, &who, &key, &args));
    assert!(ok, "{err}");
    let cursor: String = serde_json::from_str(out.trim()).unwrap_or_else(|e| panic!("{e}: {out}"));
    w.agents.saved.insert(id.clone(), cursor);
    w.agents.bodies.insert(id, body);
}

#[when(
    regex = r#"^the Rust agent "([\w-]+)" of tenant "(\w+)" answers every request in its mailbox(, and is killed before its commit)?$"#
)]
async fn rust_agent(w: &mut Mesh, id: String, tenant: String, killed: String) {
    let client = sdk(w);
    let mut c = client.mailbox(&tenant, &id).await.unwrap();
    let mut answered = 0;
    loop {
        let evs = c.poll(1 << 20).await.unwrap();
        if evs.is_empty() {
            break;
        }
        for e in evs {
            let m = Message::decode(&e.payload).unwrap();
            // what the HTTP SDK sent is the Rust SDK's encoding of what it holds, byte for byte
            assert_eq!(m.encode(), e.payload.to_vec(), "{m:?}");
            let body = String::from_utf8(m.body.to_vec()).unwrap();
            send(
                w,
                &m.reply_to,
                &format!("agent-{id}"),
                &[m.reply(answer(&m.id, &body))],
            )
            .await;
            answered += 1;
        }
    }
    assert!(answered > 0, "no request in the mailbox of {id}");
    if killed.is_empty() {
        c.commit().await.unwrap();
    }
}

/// `who`'s wait for request `id`'s reply on `reply_to`, of `ms`, from the cursor saved with
/// request `from` if one is named.
fn wait(w: &Mesh, who: &str, key: &str, reply_to: &str, id: &str, ms: u64, from: &str) -> Command {
    let ms = ms.to_string();
    let mut args = vec!["reply", reply_to, id, ms.as_str()];
    if !from.is_empty() {
        args.push(&w.agents.saved[from]);
    }
    crate::clients::client(w, who, key, &args)
}

#[then(
    regex = r#"^(the TypeScript SDK|the Python SDK) takes the reply to "([\w-]+)" from stream "([\w/-]+)" with key "(\w+)"(?: from the position saved with "([\w-]+)")?$"#
)]
async fn sdk_reply(
    w: &mut Mesh,
    who: String,
    id: String,
    reply_to: String,
    key: String,
    from: String,
) {
    let (ok, out, err) = crate::clients::ran(wait(w, &who, &key, &reply_to, &id, 20_000, &from));
    assert!(ok, "{err}");
    let want = serde_json::to_string(&answer(&id, &w.agents.bodies[&id])).unwrap();
    assert_eq!(out.trim(), want);
}

#[then(
    regex = r#"^(the TypeScript SDK|the Python SDK)'s wait for the reply to "([\w-]+)" from stream "([\w/-]+)" with key "(\w+)" ends with none within (\d+) ms$"#
)]
async fn sdk_no_reply(
    w: &mut Mesh,
    who: String,
    id: String,
    reply_to: String,
    key: String,
    ms: u64,
) {
    let t0 = Instant::now();
    let (ok, out, err) = crate::clients::ran(wait(w, &who, &key, &reply_to, &id, ms, ""));
    assert!(ok, "{err}");
    assert_eq!(out.trim(), "none");
    assert!(
        t0.elapsed() < Duration::from_millis(ms + 10_000),
        "{:?}",
        t0.elapsed()
    );
}

#[when(
    regex = r#"^(the TypeScript SDK|the Python SDK)'s wait for the reply to "([\w-]+)" from stream "([\w/-]+)" with key "(\w+)" is killed after (\d+) ms$"#
)]
async fn sdk_wait_killed(
    w: &mut Mesh,
    who: String,
    id: String,
    reply_to: String,
    key: String,
    ms: u64,
) {
    let mut c = wait(w, &who, &key, &reply_to, &id, 60_000, &id);
    let mut child = c.stdout(Stdio::null()).spawn().unwrap();
    tokio::time::sleep(Duration::from_millis(ms)).await;
    assert!(
        child.try_wait().unwrap().is_none(),
        "the wait ended before it was killed"
    );
    child.kill().unwrap();
    child.wait().unwrap();
}

#[when(regex = r#"^an older gateway wrote (\d+) encoded events to stream "([\w/-]+)"$"#)]
async fn older_encoded(w: &mut Mesh, n: usize, stream: String) {
    // (as a gateway from before streams under agents/ were raw wrote them: its writer, its
    // events in the codec's format version 1, the one it had)
    let mut p = sdk(w).producer(&stream, "http-older");
    for i in 0..n {
        p.send(i as u64, &[], &crate::v1_stored_event());
    }
    p.sync().await.unwrap();
}

#[then(
    regex = r#"^a read and a tail of stream "([\w/-]+)" over HTTP with key "(\w+)" are refused, saying it holds encoded events, and give none of their bytes$"#
)]
async fn encoded_refused(w: &mut Mesh, stream: String, key: String) {
    let (status, said) = curl(w, &key, &[], &format!("/v1/streams/{stream}/events"));
    assert_eq!(status, 502, "{said}");
    assert!(said.contains("encoded event"), "{said}");
    let (status, said) = curl(w, &key, &["-N"], &format!("/v1/streams/{stream}/tail"));
    assert_eq!(status, 200, "{said}");
    assert!(
        said.contains("event: error") && said.contains("encoded event"),
        "{said}"
    );
    assert!(!said.contains("data: {\"cursor\""), "{said}");
}
