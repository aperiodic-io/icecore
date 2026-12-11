//! An agent's tasks over A2A (features/a2a.feature): the A2A Python SDK's client calls an
//! agent at the service's gateway's `/a2a/<agent>`; the agent's worker (here) reads the
//! agent's inbox stream through the HTTP door and writes its tasks with `icecore.UpdateTask`.

use super::*;
use serde_json::{Value, json};
use std::io::BufRead;

const REPO: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");

/// What a scenario's SDK client printed, and the task it sent its message to.
#[derive(Debug, Default)]
pub struct A2a {
    lines: Vec<String>,
    task: String,
    agent: String,
    lost: usize,
}

/// The SDK client, to agent `agent` through the door at `port` as `tenant`, doing `args`.
fn sdk(port: u16, tenant: &str, agent: &str, args: &[&str]) -> Command {
    let mut c = Command::new("python3");
    c.arg(format!(
        "{REPO}/crates/cluster/tests/acceptance/a2a_client.py"
    ))
    .arg(format!("http://127.0.0.1:{port}/a2a/{agent}"))
    .arg(format!("tok-{tenant}"))
    .args(args)
    .stdout(Stdio::piped())
    .stderr(Stdio::piped());
    c
}

/// Runs the SDK client to its end: its lines (it must have succeeded).
fn sdk_run(w: &Mesh, tenant: &str, agent: &str, args: &[&str]) -> Vec<String> {
    let out = sdk(w.http_port.unwrap(), tenant, agent, args)
        .output()
        .unwrap_or_else(|e| panic!("python3 does not run (is it installed?): {e}"));
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "the SDK client failed: {said}");
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(String::from)
        .collect()
}

/// The JSON after `word ` on the last line of `lines` that has it.
fn last(lines: &[String], word: &str) -> Value {
    let prefix = format!("{word} ");
    let line = lines.iter().rev().find_map(|l| l.strip_prefix(&prefix));
    serde_json::from_str(line.unwrap_or_else(|| panic!("no {word} in {lines:?}"))).unwrap()
}

/// The worker's request to the agent's endpoint as `tenant`: the answer.
fn rpc(w: &Mesh, tenant: &str, agent: &str, method: &str, params: Value) -> Value {
    let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
    let args = [
        "-X",
        "POST",
        "-H",
        "content-type: application/json",
        "--data-binary",
    ];
    let (status, said) = curl(
        w,
        tenant,
        &[&args[..], &[&body.to_string()]].concat(),
        &format!("/a2a/{agent}"),
    );
    assert_eq!(status, 200, "{said}");
    serde_json::from_str(&said).unwrap()
}

/// The worker's update of task `task`: the task after it.
fn update(w: &Mesh, tenant: &str, agent: &str, kind: &str, mut body: Value, task: &str) -> Value {
    body["taskId"] = json!(task);
    let said = rpc(w, tenant, agent, "icecore.UpdateTask", json!({ kind: body }));
    assert!(said.get("error").is_none(), "{said}");
    said["result"].clone()
}

/// The messages agent `agent`'s inbox holds, as its worker reads them.
fn inbox(w: &Mesh, tenant: &str, agent: &str) -> Vec<Value> {
    let (status, said) = curl(w, tenant, &[], &format!("/v1/streams/{agent}/inbox/events"));
    assert_eq!(status, 200, "{said}");
    let page: Value = serde_json::from_str(&said).unwrap();
    (page["events"].as_array().unwrap().iter())
        .map(|e| serde_json::from_str(e["text"].as_str().unwrap()).unwrap())
        .collect()
}

/// The worker takes the inbox's first message, once there is one: its task's id.
async fn take(w: &Mesh, tenant: &str, agent: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(m) = inbox(w, tenant, agent).first() {
            return m["message"]["taskId"].as_str().unwrap().into();
        }
        assert!(Instant::now() < deadline, "nothing came to the inbox");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Waits until `lines` holds `n` lines that start with `word`.
async fn heard(lines: &std::sync::Mutex<Vec<String>>, word: &str, n: usize) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let got = lines
            .lock()
            .unwrap()
            .iter()
            .filter(|l| l.starts_with(word))
            .count();
        if got >= n {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{n} {word} never came: {:?}",
            lines.lock().unwrap()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn status(state: &str) -> Value {
    json!({"status": {"state": state}})
}

fn artifact(text: &str, append: bool) -> Value {
    json!({"append": append, "artifact": {"artifactId": "answer", "parts": [{"text": text}]}})
}

#[when(
    regex = r#"^the A2A Python SDK streams message "([\w-]+)" to agent "([\w/-]+)" as tenant "(\w+)" while the agent's worker works its task, and the gateway is killed and restarted mid-stream$"#
)]
async fn streams_through_a_restart(w: &mut Mesh, message: String, agent: String, tenant: String) {
    let mut child = sdk(w.http_port.unwrap(), &tenant, &agent, &["stream", &message])
        .spawn()
        .unwrap_or_else(|e| panic!("python3 does not run (is it installed?): {e}"));
    let lines = Arc::new(std::sync::Mutex::new(vec![]));
    let reader = {
        let (out, lines) = (child.stdout.take().unwrap(), lines.clone());
        std::thread::spawn(move || {
            for l in std::io::BufReader::new(out).lines() {
                lines.lock().unwrap().push(l.unwrap());
            }
        })
    };
    let task = take(w, &tenant, &agent).await;
    update(
        w,
        &tenant,
        &agent,
        "statusUpdate",
        status("TASK_STATE_WORKING"),
        &task,
    );
    update(
        w,
        &tenant,
        &agent,
        "artifactUpdate",
        artifact("part 1", false),
        &task,
    );
    // the task, working, the first part: then the gateway goes, under the stream
    heard(&lines, "event", 3).await;
    restart_gateway(w).await;
    heard(&lines, "resubscribed", 1).await;
    // the worker goes on through the gateway started again, which holds nothing of the task
    update(
        w,
        &tenant,
        &agent,
        "artifactUpdate",
        artifact("part 2", true),
        &task,
    );
    update(
        w,
        &tenant,
        &agent,
        "statusUpdate",
        status("TASK_STATE_COMPLETED"),
        &task,
    );
    let out = tokio::task::spawn_blocking(move || child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    reader.join().unwrap();
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "the SDK client failed: {said}");
    w.a2a.lines = std::mem::take(&mut *lines.lock().unwrap());
    w.a2a.task = task;
}

#[then(
    regex = r"^the SDK heard the task and its updates up to the restart, then the task as it stood and the rest, each once and in order$"
)]
async fn heard_through_the_restart(w: &mut Mesh) {
    let lines = &w.a2a.lines;
    let broken = lines
        .iter()
        .position(|l| l == "broken")
        .expect("the stream broke");
    let events = |ls: &[String]| -> Vec<Value> {
        (ls.iter().filter_map(|l| l.strip_prefix("event ")))
            .map(|e| serde_json::from_str(e).unwrap())
            .collect()
    };
    let (before, after) = (events(&lines[..broken]), events(&lines[broken..]));
    let state = |e: &Value| {
        e["status"]["state"]
            .as_str()
            .unwrap_or_default()
            .to_string()
    };
    assert_eq!(before.len(), 3, "{before:?}");
    assert_eq!(before[0]["task"]["id"], json!(w.a2a.task));
    assert_eq!(state(&before[0]["task"]), "TASK_STATE_SUBMITTED");
    assert_eq!(state(&before[1]["statusUpdate"]), "TASK_STATE_WORKING");
    assert_eq!(
        before[2]["artifactUpdate"]["artifact"]["parts"],
        json!([{"text": "part 1"}])
    );
    assert_eq!(after.len(), 3, "{after:?}");
    assert_eq!(state(&after[0]["task"]), "TASK_STATE_WORKING");
    assert_eq!(
        after[0]["task"]["artifacts"][0]["parts"],
        json!([{"text": "part 1"}])
    );
    assert_eq!(
        after[1]["artifactUpdate"]["artifact"]["parts"],
        json!([{"text": "part 2"}])
    );
    assert_eq!(state(&after[2]["statusUpdate"]), "TASK_STATE_COMPLETED");
}

#[then(regex = r"^the SDK read the task completed, with its artifact whole and its message$")]
async fn read_whole(w: &mut Mesh) {
    let t = last(&w.a2a.lines, "task");
    assert_eq!(t["id"], json!(w.a2a.task));
    assert_eq!(t["status"]["state"], "TASK_STATE_COMPLETED");
    let parts = json!([{"text": "part 1"}, {"text": "part 2"}]);
    assert_eq!(
        t["artifacts"],
        json!([{"artifactId": "answer", "parts": parts}]),
        "{t}"
    );
    assert_eq!(t["history"][0]["parts"], json!([{"text": "hello"}]), "{t}");
}

#[when(
    regex = r#"^the A2A Python SDK sends message "([\w-]+)" to agent "([\w/-]+)" as tenant "(\w+)" through a network that loses every (\d+)nd answer, until it is answered$"#
)]
async fn sends_through_loss(
    w: &mut Mesh,
    message: String,
    agent: String,
    tenant: String,
    nth: usize,
) {
    let (relay, lost) = super::otlp::lossy_relay(w.http_port.unwrap(), nth).await;
    let child = sdk(relay, &tenant, &agent, &["send", &message])
        .spawn()
        .unwrap();
    let out = tokio::task::spawn_blocking(move || child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "the SDK client failed: {said}");
    w.a2a.lines = String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(String::from)
        .collect();
    w.a2a.lost = lost.load(Ordering::Relaxed);
    w.a2a.agent = agent;
}

#[then(
    regex = r#"^agent "([\w/-]+)" holds one task, of message "([\w-]+)", queued for its worker once for each time the SDK sent it$"#
)]
async fn one_task(w: &mut Mesh, agent: String, message: String) {
    let tries: usize = (w.a2a.lines.iter())
        .find_map(|l| l.strip_prefix("tries "))
        .expect("tries")
        .parse()
        .unwrap();
    assert!(
        tries >= 2 && w.a2a.lost >= 1,
        "no answer was lost: the scenario tried no retry"
    );
    let t = last(&w.a2a.lines, "task");
    let (status, said) = curl(
        w,
        "acme",
        &[],
        &format!("/v1/streams?prefix={agent}/tasks/"),
    );
    assert_eq!(status, 200, "{said}");
    let list: Value = serde_json::from_str(&said).unwrap();
    let id = t["id"].as_str().unwrap();
    assert_eq!(
        list["streams"],
        json!([format!("{agent}/tasks/{id}")]),
        "{said}"
    );
    let queued = inbox(w, "acme", &agent);
    assert_eq!(queued.len(), tries, "{queued:?}");
    for q in &queued {
        assert_eq!(q["message"]["messageId"], json!(message));
        assert_eq!(q["message"]["taskId"], json!(id));
    }
}

#[when(
    regex = r#"^the A2A Python SDK sends message "([\w-]+)" to agent "([\w/-]+)" as tenant "(\w+)"$"#
)]
async fn sends(w: &mut Mesh, message: String, agent: String, tenant: String) {
    let lines = sdk_run(w, &tenant, &agent, &["send", &message]);
    w.a2a.task = last(&lines, "task")["id"].as_str().unwrap().into();
    w.a2a.agent = agent;
}

#[when(
    regex = r#"^the worker of agent "([\w/-]+)" takes its task and marks it working as tenant "(\w+)"$"#
)]
async fn works(w: &mut Mesh, agent: String, tenant: String) {
    let task = take(w, &tenant, &agent).await;
    assert_eq!(task, w.a2a.task);
    let t = update(
        w,
        &tenant,
        &agent,
        "statusUpdate",
        status("TASK_STATE_WORKING"),
        &task,
    );
    assert_eq!(t["status"]["state"], "TASK_STATE_WORKING");
}

#[when(regex = r#"^the A2A Python SDK cancels the task as tenant "(\w+)"$"#)]
async fn cancels(w: &mut Mesh, tenant: String) {
    let (agent, task) = (w.a2a.agent.clone(), w.a2a.task.clone());
    let lines = sdk_run(w, &tenant, &agent, &["cancel", &task]);
    assert_eq!(
        last(&lines, "task")["status"]["state"],
        "TASK_STATE_CANCELED"
    );
}

#[then(
    regex = r#"^the worker's update completing the task is refused as tenant "(\w+)": the task is canceled$"#
)]
async fn completion_refused(w: &mut Mesh, tenant: String) {
    let (agent, task) = (w.a2a.agent.clone(), w.a2a.task.clone());
    let mut body = status("TASK_STATE_COMPLETED");
    body["taskId"] = json!(task);
    let said = rpc(
        w,
        &tenant,
        &agent,
        "icecore.UpdateTask",
        json!({"statusUpdate": body}),
    );
    assert_eq!(said["error"]["code"], -32004, "{said}");
    assert!(
        said["error"]["message"]
            .as_str()
            .unwrap()
            .contains("CANCELED"),
        "{said}"
    );
}

#[then(regex = r#"^the A2A Python SDK reads the task canceled as tenant "(\w+)"$"#)]
async fn reads_canceled(w: &mut Mesh, tenant: String) {
    let (agent, task) = (w.a2a.agent.clone(), w.a2a.task.clone());
    let t = last(&sdk_run(w, &tenant, &agent, &["get", &task]), "task");
    assert_eq!(t["status"]["state"], "TASK_STATE_CANCELED", "{t}");
    assert_eq!(t["history"][0]["parts"], json!([{"text": "hello"}]), "{t}");
}

#[then(
    regex = r#"^tenant "(\w+)" reads nothing of agent "([\w/-]+)"'s inbox, and its update completing the task is refused$"#
)]
async fn client_is_no_worker(w: &mut Mesh, tenant: String, agent: String) {
    let (status, said) = curl(
        w,
        &tenant,
        &[],
        &format!("/v1/streams/{agent}/inbox/events"),
    );
    assert_eq!(status, 403, "{said}");
    let body = json!({"jsonrpc": "2.0", "id": 1, "method": "icecore.UpdateTask", "params":
        {"statusUpdate": {"taskId": w.a2a.task, "status": {"state": "TASK_STATE_COMPLETED"}}}});
    let args = [
        "-X",
        "POST",
        "-H",
        "content-type: application/json",
        "--data-binary",
    ];
    let body = body.to_string();
    let args = [&args[..], &[body.as_str()]].concat();
    let (status, said) = curl(w, &tenant, &args, &format!("/a2a/{agent}"));
    assert_eq!(status, 403, "{said}");
    let said: Value = serde_json::from_str(&said).unwrap();
    assert_eq!(said["error"]["data"]["code"], "forbidden", "{said}");
}

#[then(
    regex = r#"^a request of (\d+) MiB to agent "([\w/-]+)" as tenant "(\w+)" is refused (\d+): (.+)$"#
)]
async fn oversized(
    w: &mut Mesh,
    mib: usize,
    agent: String,
    tenant: String,
    status: u16,
    why: String,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let at = ("127.0.0.1", w.http_port.unwrap());
    let mut s = tokio::net::TcpStream::connect(at).await.unwrap();
    // (the head alone: the door answers before a byte of the body comes)
    let head = format!(
        "POST /a2a/{agent} HTTP/1.1\r\nhost: x\r\nauthorization: Bearer tok-{tenant}\r\ncontent-length: {}\r\n\r\n",
        mib << 20
    );
    s.write_all(head.as_bytes()).await.unwrap();
    let mut got = String::new();
    while !got.contains(&why) {
        let mut b = [0; 4096];
        let n = tokio::time::timeout(Duration::from_secs(10), s.read(&mut b)).await;
        let n = n.expect("an answer").unwrap();
        assert!(n > 0, "{got}");
        got.push_str(&String::from_utf8_lossy(&b[..n]));
    }
    assert!(got.starts_with(&format!("HTTP/1.1 {status}")), "{got}");
}

#[then(
    regex = r#"^the card of agent "([\w/-]+)" read as tenant "(\w+)" with Host "([^"]+)" (?:names "([^"]+)"|is refused (\d+))$"#
)]
async fn card_with_host(
    w: &mut Mesh,
    agent: String,
    tenant: String,
    host: String,
    names: String,
    refused: String,
) {
    let path = format!("/a2a/{agent}/.well-known/agent-card.json");
    let host = format!("Host: {host}");
    let (status, said) = curl(w, &tenant, &["-H", &host], &path);
    if !refused.is_empty() {
        assert_eq!(status.to_string(), refused, "{said}");
        return;
    }
    assert_eq!(status, 200, "{said}");
    let card: serde_json::Value = serde_json::from_str(&said).unwrap();
    assert_eq!(
        card["supportedInterfaces"][0]["url"],
        names.as_str(),
        "{said}"
    );
}

#[then(
    regex = r#"^tenant "(\w+)"'s cancel of the task is refused as one of no task, before and after the worker completes it as tenant "(\w+)"$"#
)]
async fn cancel_says_nothing(w: &mut Mesh, other: String, owner: String) {
    let (agent, task) = (w.a2a.agent.clone(), w.a2a.task.clone());
    let cancel = |w: &Mesh, id: &str| {
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": "CancelTask", "params": {"id": id}});
        let args = [
            "-X",
            "POST",
            "-H",
            "content-type: application/json",
            "--data-binary",
        ];
        let body = body.to_string();
        let args = [&args[..], &[body.as_str()]].concat();
        let (status, said) = curl(w, &other, &args, &format!("/a2a/{agent}"));
        let said: Value = serde_json::from_str(&said).unwrap();
        (
            status,
            said["error"]["code"].clone(),
            said["error"]["data"]["code"].clone(),
        )
    };
    let none = cancel(w, &"0".repeat(32));
    assert_eq!(none.0, 403, "{none:?}");
    assert_eq!(cancel(w, &task), none, "a working task");
    update(
        w,
        &owner,
        &agent,
        "statusUpdate",
        status("TASK_STATE_COMPLETED"),
        &task,
    );
    assert_eq!(cancel(w, &task), none, "a completed task");
}
