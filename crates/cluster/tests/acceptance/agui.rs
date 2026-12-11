//! AG-UI threads (features/agui.feature): an agent posts its events to a thread through the
//! service's gateway, and devices read it as AG-UI SSE and steer it, with `curl` as each.

use super::*;
use serde_json::{Value, json};
use std::collections::HashMap;

/// What the scenario's agent posted, by thread (its events, its input), and who follows one.
#[derive(Debug, Default)]
pub struct Agui {
    posted: HashMap<String, Vec<Value>>,
    input: HashMap<String, Vec<Value>>,
    following: HashMap<String, Follower>,
    /// The agent's last post: its path and body.
    last: Option<(String, String)>,
}

/// A device following a thread (or its input): its `curl`, the files each connection wrote,
/// and how it asks (its tenant or link, its origin).
#[derive(Debug)]
struct Follower {
    child: Option<Child>,
    files: Vec<PathBuf>,
    thread: String,
    input: bool,
    tenant: String,
    link: Option<String>,
    origin: Option<String>,
}

impl Drop for Agui {
    fn drop(&mut self) {
        for f in self.following.values_mut() {
            f.stop();
        }
    }
}

impl Follower {
    fn stop(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }

    /// What it got, across its connections: each message's id and event.
    fn got(&self) -> Vec<(Option<u64>, Value)> {
        let all = self
            .files
            .iter()
            .map(|f| std::fs::read_to_string(f).unwrap_or_default());
        all.flat_map(|text| sse(&text)).collect()
    }
}

/// Each message of AG-UI SSE in `text` (a head before it passed over): its id and its event.
fn sse(text: &str) -> Vec<(Option<u64>, Value)> {
    let (mut out, mut id) = (vec![], None);
    for line in text.lines() {
        if let Some(i) = line.strip_prefix("id: ") {
            id = i.trim().parse().ok();
        } else if let Some(d) = line.strip_prefix("data: ") {
            out.push((id.take(), serde_json::from_str(d).expect("an event")));
        }
    }
    out
}

fn path(thread: &str, input: bool) -> String {
    format!(
        "/v1/agui/threads/{thread}/{}",
        if input { "input" } else { "events" }
    )
}

/// A run's events: started, each message's start, content and end, finished.
fn run(thread: &str, run: usize, messages: usize) -> Vec<Value> {
    let r = format!("r{run}");
    let mut out = vec![json!({"type": "RUN_STARTED", "threadId": thread, "runId": r})];
    for m in 0..messages {
        let id = format!("{r}-m{m}");
        out.push(json!({"type": "TEXT_MESSAGE_START", "messageId": id, "role": "assistant"}));
        out.push(json!({"type": "TEXT_MESSAGE_CONTENT", "messageId": id, "delta": format!("part {m} of the answer")}));
        out.push(json!({"type": "TEXT_MESSAGE_END", "messageId": id}));
    }
    out.push(json!({"type": "RUN_FINISHED", "threadId": thread, "runId": r}));
    out
}

#[when(
    regex = r#"^the agent of tenant "(\w+)" posts a run of (\d+) text messages to thread "([\w-]+)"( at offset (\d+))?$"#
)]
async fn posts_run(
    w: &mut Mesh,
    tenant: String,
    n: usize,
    thread: String,
    at: String,
    offset: String,
) {
    let runs = w.agui.posted.get(&thread).map_or(0, |p| {
        p.iter().filter(|e| e["type"] == "RUN_STARTED").count()
    });
    let events = run(&thread, runs, n);
    // (as an AG-UI agent answers: server-sent events)
    let body: String = events.iter().map(|e| format!("data: {e}\n\n")).collect();
    let expect = format!("Icecore-Expect-Seq: {offset}");
    let mut args = vec!["-X", "POST", "--data-binary", &body];
    if !at.is_empty() {
        args.extend(["-H", &expect]);
    }
    let (status, said) = curl(w, &tenant, &args, &path(&thread, false));
    assert_eq!(status, 200, "{said}");
    let posted = w.agui.posted.entry(thread.clone()).or_default();
    posted.extend(events);
    let next: Value = serde_json::from_str(&said).unwrap();
    assert_eq!(
        next["next_seq"].as_u64(),
        Some(posted.len() as u64),
        "{said}"
    );
    w.agui.last = Some((format!("{tenant} {thread}"), body));
}

#[then(
    regex = r#"^the agent's post again at offset (\d+) is refused 409, saying the thread's next offset is (\d+)$"#
)]
async fn post_again(w: &mut Mesh, offset: u64, next: u64) {
    let (who, body) = w.agui.last.clone().expect("a post");
    let (tenant, thread) = who.split_once(' ').unwrap();
    let expect = format!("Icecore-Expect-Seq: {offset}");
    let args = ["-X", "POST", "--data-binary", &body, "-H", &expect];
    let (status, said) = curl(w, tenant, &args, &path(thread, false));
    assert_eq!(status, 409, "{said}");
    let said: Value = serde_json::from_str(&said).unwrap();
    assert_eq!(
        (said["code"].as_str(), said["next_seq"].as_u64()),
        (Some("seq_mismatch"), Some(next)),
        "{said}"
    );
}

#[then(
    regex = r#"^the agent's post of a "(\w+)" event with no "(\w+)" to thread "([\w-]+)" is refused 400, saying why$"#
)]
async fn post_bad(w: &mut Mesh, ty: String, field: String, thread: String) {
    let bad = json!({"type": ty, "messageId": "m", "delta": "d"});
    let bad = bad
        .as_object()
        .unwrap()
        .clone()
        .into_iter()
        .filter(|(k, _)| *k != field);
    let bad = Value::Object(bad.collect());
    let body = json!([{"type": "STEP_STARTED", "stepName": "s"}, bad]).to_string();
    let (status, said) = curl(
        w,
        "acme",
        &["-X", "POST", "--data-binary", &body],
        &path(&thread, false),
    );
    assert_eq!(status, 400, "{said}");
    assert!(said.contains(&ty) && said.contains(&field), "{said}");
}

#[when(
    regex = r#"^the agent of tenant "(\w+)" posts an event of type "(\w+)", which AG-UI 1.0 does not name, to thread "([\w-]+)"$"#
)]
async fn posts_later(w: &mut Mesh, tenant: String, ty: String, thread: String) {
    let e = json!({"type": ty, "title": "later"});
    let args = ["-X", "POST", "--data-binary", &e.to_string()];
    let (status, said) = curl(w, &tenant, &args, &path(&thread, false));
    assert_eq!(status, 200, "{said}");
    w.agui.posted.entry(thread).or_default().push(e);
}

#[then(
    regex = r#"^a device of tenant "(\w+)" reads thread "([\w-]+)" from (its start|offset (\d+)) and gets each event the agent posted(?: from there)?, in order$"#
)]
async fn reads(w: &mut Mesh, tenant: String, thread: String, _from: String, offset: String) {
    let from: usize = offset.parse().unwrap_or(0);
    let q = format!("{}?follow=0&offset={from}", path(&thread, false));
    let posted = &w.agui.posted[&thread];
    let want: Vec<_> = (posted.iter().enumerate().skip(from))
        .map(|(i, e)| (Some(i as u64 + 1), e.clone()))
        .collect();
    // (the post's last event is read once its owner's tell reaches the nodes: soon after)
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (status, said) = curl(w, &tenant, &[], &q);
        let got = sse(&said);
        assert!(status == 200 && want.starts_with(&got), "{said}");
        if got == want {
            return;
        }
        assert!(Instant::now() < deadline, "{said}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Starts a follower's next connection: from the start, or after the last id it got.
fn connect(w: &Mesh, f: &mut Follower) {
    let mut url = format!(
        "http://127.0.0.1:{}{}",
        w.http_port.unwrap(),
        path(&f.thread, f.input)
    );
    let mut c = Command::new("curl");
    c.args(["-sS", "-N", "--max-time", "120", "-D", "-"]);
    match &f.link {
        Some(link) => url.push_str(&format!("?share={}", w.viewer.links[link])),
        None => {
            let token = w
                .keys
                .get(&f.tenant)
                .cloned()
                .unwrap_or(format!("tok-{}", f.tenant));
            c.args(["-H", &format!("Authorization: Bearer {token}")]);
        }
    }
    if let Some(o) = &f.origin {
        c.args(["-H", &format!("Origin: {o}")]);
    }
    if let Some(id) = f.got().iter().rev().find_map(|(id, _)| *id) {
        c.args(["-H", &format!("Last-Event-ID: {id}")]);
    }
    let file = w
        .root()
        .join(format!("follower-{}-{}.txt", f.thread, f.files.len()));
    let child = (c
        .arg(url)
        .stdout(std::fs::File::create(&file).unwrap())
        .stderr(Stdio::null()))
    .spawn()
    .expect("curl");
    (f.child, f.files) = (Some(child), [f.files.clone(), vec![file]].concat());
}

async fn follow(w: &mut Mesh, name: String, f: Follower) {
    let mut f = f;
    connect(w, &mut f);
    w.agui.following.insert(name, f);
    // (the tail open before what the scenario does next)
    tokio::time::sleep(Duration::from_millis(500)).await;
}

#[when(
    regex = r#"^(?:device|agent) "(\w+)" of tenant "(\w+)" follows (the input of )?thread "([\w-]+)"$"#
)]
async fn follows(w: &mut Mesh, name: String, tenant: String, input: String, thread: String) {
    let input = !input.is_empty();
    let f = Follower {
        child: None,
        files: vec![],
        thread,
        input,
        tenant,
        link: None,
        origin: None,
    };
    follow(w, name, f).await;
}

#[when(regex = r#"^a page from "([^"]+)" follows thread "([\w-]+)" with link "(\w+)"$"#)]
async fn page_follows(w: &mut Mesh, origin: String, thread: String, link: String) {
    let f = Follower {
        child: None,
        files: vec![],
        thread,
        input: false,
        tenant: String::new(),
        link: Some(link),
        origin: Some(origin),
    };
    follow(w, "page".into(), f).await;
}

#[when(regex = r#"^(?:device|agent) "(\w+)" drops$"#)]
async fn drops(w: &mut Mesh, name: String) {
    w.agui.following.get_mut(&name).expect("a follower").stop();
}

#[when(regex = r#"^(?:device|agent) "(\w+)" reconnects with the last id it got$"#)]
async fn reconnects(w: &mut Mesh, name: String) {
    let mut f = w.agui.following.remove(&name).expect("a follower");
    f.stop();
    connect(w, &mut f);
    w.agui.following.insert(name, f);
}

/// Waits until follower `name` has every event (or input) of its thread posted, then checks
/// it got each once, in order, its ids the offsets after them.
async fn has_each(w: &mut Mesh, name: &str) -> String {
    let f = &w.agui.following[name];
    let want = match f.input {
        false => &w.agui.posted[&f.thread],
        true => &w.agui.input[&f.thread],
    };
    let want: Vec<_> = want
        .iter()
        .enumerate()
        .map(|(i, e)| (Some(i as u64 + 1), e.clone()))
        .collect();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let got = f.got();
        if got.len() >= want.len() || Instant::now() > deadline {
            assert_eq!(got, want, "{:?}", f.files);
            return f
                .files
                .iter()
                .map(|f| std::fs::read_to_string(f).unwrap())
                .collect();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[then(
    regex = r#"^(?:device|agent) "(\w+)" has each (?:event|input) of thread "([\w-]+)" once, in order$"#
)]
async fn device_has(w: &mut Mesh, name: String, _thread: String) {
    has_each(w, &name).await;
}

#[then(
    regex = r#"^the page has each event of thread "([\w-]+)" once, in order, and the gateway allowed its origin$"#
)]
async fn page_has(w: &mut Mesh, _thread: String) {
    let got = has_each(w, "page").await;
    let origin = w.agui.following["page"].origin.clone().unwrap();
    let allowed = format!("access-control-allow-origin: {origin}");
    assert!(
        got.lines().any(|l| l.eq_ignore_ascii_case(&allowed)),
        "{got}"
    );
}

#[when(
    regex = r#"^a device of tenant "(\w+)" posts the user message "([^"]+)" into thread "([\w-]+)"$"#
)]
async fn posts_message(w: &mut Mesh, tenant: String, text: String, thread: String) {
    let n = w.agui.input.get(&thread).map_or(0, Vec::len);
    let input = json!({"messages": [{"id": format!("u{n}"), "role": "user", "content": text}]});
    post_input(w, &tenant, &thread, input);
}

#[when(
    regex = r#"^a device of tenant "(\w+)" resolves interrupt "([\w-]+)" in thread "([\w-]+)"$"#
)]
async fn resolves(w: &mut Mesh, tenant: String, interrupt: String, thread: String) {
    let input = json!({"resume": [{"interruptId": interrupt, "status": "resolved", "payload": {"approved": true}}]});
    post_input(w, &tenant, &thread, input);
}

fn post_input(w: &mut Mesh, tenant: &str, thread: &str, input: Value) {
    let body = input.to_string();
    let (status, said) = curl(
        w,
        tenant,
        &["-X", "POST", "--data-binary", &body],
        &path(thread, true),
    );
    assert_eq!(status, 200, "{said}");
    w.agui.input.entry(thread.into()).or_default().push(input);
}

#[then(
    regex = r#"^link "(\w+)" is refused 403 (reading|posting to) (the input of )?thread "([\w-]+)"$"#
)]
async fn link_refused(w: &mut Mesh, link: String, what: String, input: String, thread: String) {
    let q = format!(
        "{}?follow=0&share={}",
        path(&thread, !input.is_empty()),
        w.viewer.links[&link]
    );
    let args: &[&str] = match what.as_str() {
        "posting to" => &[
            "-X",
            "POST",
            "--data-binary",
            r#"{"type":"RUN_ERROR","message":"x"}"#,
        ],
        _ => &[],
    };
    let (status, said) = curl(w, "", args, &q);
    assert_eq!(status, 403, "{said}");
}
