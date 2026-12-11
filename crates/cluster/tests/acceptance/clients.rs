//! features/clients.feature: the tenant's clients (the TypeScript SDK, the Python SDK and the
//! `icecore` command) as a tenant runs them, against the service's gateway. Each SDK is run
//! from a shell by a small program with the CLI's arguments (`clients/*/test*/drive.*`). A
//! machine without `node` or `python3` fails these steps: it does not skip them. The SDKs'
//! codec is built beside them first: `clients/codec/build.sh`.
use super::*;

pub(crate) const REPO: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
const CLIENTS: [&str; 3] = ["the TypeScript SDK", "the Python SDK", "the CLI"];

/// Where the gateway's binaries are: `icecore` is built beside `icecore-gateway`.
fn bin_dir() -> PathBuf {
    let icecore = gateway_bin().with_file_name("icecore");
    assert!(
        icecore.exists(),
        "{icecore:?} is not built: cargo build -p icecore-gateway"
    );
    icecore.parent().unwrap().to_path_buf()
}

/// The tenant's environment: the service, its key, and `icecore` on the path.
fn tenant_env(w: &Mesh, c: &mut Command, key: &str) {
    let path = std::env::var("PATH").unwrap_or_default();
    c.env(
        "ICECORE_URL",
        format!("http://127.0.0.1:{}", w.http_port.unwrap()),
    )
    .env("ICECORE_KEY", &w.keys[key])
    .env("PATH", format!("{}:{path}", bin_dir().display()));
}

/// `client` asked to do `args` (the CLI's own arguments) with `key`.
pub(crate) fn client(w: &Mesh, client: &str, key: &str, args: &[&str]) -> Command {
    let mut c = match client {
        "the CLI" => Command::new("icecore"),
        "the TypeScript SDK" => {
            let mut c = Command::new("node");
            c.arg(format!("{REPO}/clients/typescript/test/drive.mjs"));
            c
        }
        "the Python SDK" => {
            let mut c = Command::new("python3");
            c.arg(format!("{REPO}/clients/python/tests/drive.py"));
            c
        }
        other => panic!("not a client: {other}"),
    };
    tenant_env(w, &mut c, key);
    c.args(args);
    c
}

/// Runs it to its end: whether it succeeded, and what it printed and said.
pub(crate) fn ran(mut c: Command) -> (bool, String, String) {
    let program = c.get_program().to_string_lossy().to_string();
    let out = c
        .output()
        .unwrap_or_else(|e| panic!("{program} does not run (is it installed?): {e}"));
    let text = |b: &[u8]| String::from_utf8_lossy(b).to_string();
    (out.status.success(), text(&out.stdout), text(&out.stderr))
}

/// The events' bodies in what a client printed: the CLI prints the door's pages, an SDK's
/// program an event a line as a JSON string.
fn bodies(out: &str) -> Vec<Vec<u8>> {
    let of = |line: &str| match serde_json::from_str(line) {
        Ok(serde_json::Value::String(body)) => vec![body.into_bytes()],
        Ok(page) => page_bodies(&page),
        Err(e) => panic!("{e}: {line}"),
    };
    out.lines().flat_map(of).collect()
}

/// What a client says when its key is not taken: the SDKs' error type, the CLI's first words.
fn refusal(client: &str) -> &'static str {
    match client {
        "the CLI" => "icecore: 401 Unauthorized",
        _ => "error: Unauthorized 401",
    }
}

/// Until the gateway takes the key (a node takes one once it has confirmed its copy of the
/// control plane, and a gateway just started asks the nodes): seconds.
async fn key_taken(w: &Mesh, key: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !ran(client(w, "the CLI", key, &["ls"])).0 {
        assert!(
            Instant::now() < deadline,
            "the gateway does not take key {key}"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// `who` appends requests `range` of the scenario's session, each from a file.
fn append(w: &Mesh, who: &str, key: &str, stream: &str, range: std::ops::Range<usize>) {
    let file = w.root().join("request.json");
    for i in range {
        std::fs::write(&file, &w.session[i]).unwrap();
        let args = ["append", stream, file.to_str().unwrap()];
        let (ok, out, err) = ran(client(w, who, key, &args));
        assert!(ok && out.contains("\"seq\""), "request {i}: {out}{err}");
    }
}

#[when(
    regex = r#"^(the TypeScript SDK|the Python SDK|the CLI) appends a session of (\d+) requests to stream "([\w/-]+)" with key "(\w+)"$"#
)]
async fn appends(w: &mut Mesh, who: String, calls: usize, stream: String, key: String) {
    key_taken(w, &key).await;
    w.session = text_session(calls);
    append(w, &who, &key, &stream, 0..calls);
}

#[when(
    regex = r#"^(the TypeScript SDK|the Python SDK) encodes a session of (\d+) requests to stream "([\w/-]+)" with key "(\w+)", sending each twice$"#
)]
async fn encodes(w: &mut Mesh, who: String, calls: usize, stream: String, key: String) {
    key_taken(w, &key).await;
    w.session = text_session(calls);
    let files: Vec<String> = (w.session.iter().enumerate())
        .map(|(i, body)| {
            let f = w.root().join(format!("request-{i}.json"));
            std::fs::write(&f, body).unwrap();
            f.display().to_string()
        })
        .collect();
    let mut args = vec!["encode", stream.as_str()];
    args.extend(files.iter().map(String::as_str));
    let (ok, out, err) = ran(client(w, &who, &key, &args));
    assert!(ok, "{out}{err}");
    // each request is where the first writer was told, and the second writer told the same
    let at: Vec<serde_json::Value> = out
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(at.len(), 2 * calls, "{out}");
    assert_eq!(
        at[..calls],
        at[calls..],
        "a retry is told where the first was stored"
    );
}

#[when(
    regex = r#"^the CLI appends the (first|last) (\d+) of a session of (\d+) requests to stream "([\w/-]+)" with key "(\w+)"$"#
)]
async fn appends_part(
    w: &mut Mesh,
    which: String,
    n: usize,
    of: usize,
    stream: String,
    key: String,
) {
    key_taken(w, &key).await;
    w.session = text_session(of);
    let range = if which == "first" { 0..n } else { of - n..of };
    append(w, "the CLI", &key, &stream, range);
}

#[then(
    regex = r#"^(the TypeScript SDK|the Python SDK|the CLI) reads the session's requests from stream "([\w/-]+)" with key "(\w+)", each whole$"#
)]
async fn reads(w: &mut Mesh, who: String, stream: String, key: String) {
    let (ok, out, err) = ran(client(w, &who, &key, &["read", &stream]));
    assert!(ok, "{err}");
    let got = bodies(&out);
    assert_eq!(got.len(), w.session.len(), "{err}");
    assert!(got == w.session, "not the requests sent");
}

#[then(
    regex = r#"^the TypeScript SDK, the Python SDK and the CLI each list the tenant's (\d+) streams with key "(\w+)"$"#
)]
async fn lists(w: &mut Mesh, streams: usize, key: String) {
    let (_, want, _) = ran(client(w, "the CLI", &key, &["ls"]));
    assert_eq!(want.lines().count(), streams, "{want}");
    for who in CLIENTS {
        let (ok, out, err) = ran(client(w, who, &key, &["ls"]));
        assert!(ok && out == want, "{who}: {out}{err}");
    }
}

#[when(
    regex = r#"^the TypeScript SDK, the Python SDK and the CLI each tail stream "([\w/-]+)" with key "(\w+)"$"#
)]
async fn tails(w: &mut Mesh, stream: String, key: String) {
    key_taken(w, &key).await;
    for (i, who) in CLIENTS.into_iter().enumerate() {
        let out = w.root().join(format!("tail-{i}.out"));
        let file = |p: &Path| std::fs::File::create(p).unwrap();
        let mut c = client(w, who, &key, &["tail", &stream]);
        c.stdout(file(&out))
            .stderr(file(&out.with_extension("err")));
        let child = c
            .spawn()
            .unwrap_or_else(|e| panic!("{who} does not run: {e}"));
        w.client_tails.push((who.to_string(), child, out));
    }
}

#[then(regex = r"^each tail has given the session's first (\d+) requests, each once and in order$")]
async fn tails_gave(w: &mut Mesh, n: usize) {
    let deadline = Instant::now() + Duration::from_secs(60);
    for (who, _, out) in &w.client_tails {
        // (a line is read once it is whole: a tail prints while this reads)
        let whole = || {
            let said = std::fs::read_to_string(out).unwrap();
            said[..said.rfind('\n').map_or(0, |end| end + 1)].to_string()
        };
        while bodies(&whole()).len() < n && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // (one that would give a request twice has had time to)
        tokio::time::sleep(Duration::from_millis(300)).await;
        let got = bodies(&whole());
        let err = std::fs::read_to_string(out.with_extension("err")).unwrap();
        assert_eq!(got.len(), n, "{who}: {err}");
        assert!(
            got == w.session[..n],
            "{who}: not the requests sent, in order"
        );
    }
}

#[then(
    regex = r"^each tail ends with its client's error for a key that is not taken within (\d+) seconds$"
)]
async fn tails_end(w: &mut Mesh, secs: u64) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    for (who, child, out) in &mut w.client_tails {
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < deadline, "{who}'s tail is still open");
            tokio::time::sleep(Duration::from_millis(200)).await;
        };
        let err = std::fs::read_to_string(out.with_extension("err")).unwrap();
        let last = err.lines().last().unwrap_or("");
        assert!(
            !status.success() && last.starts_with(refusal(who)),
            "{who}: {status}: {err}"
        );
    }
}

/// `curl` of a live read with `key`, in the background, writing what it reads to `out`.
fn live(w: &Mesh, key: &str, args: &[&str], path: &str, out: &Path) -> Child {
    let url = format!("http://127.0.0.1:{}{path}", w.http_port.unwrap());
    Command::new("curl")
        .args(["-sSN", "--max-time", "120", "-o"])
        .arg(out)
        .args(["-H", &format!("Authorization: Bearer {}", w.keys[key])])
        .args(args)
        .arg(url)
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("curl")
}

#[when(
    regex = r#"^a client with no SDK tails stream "([\w/-]+)", follows durable stream "([\w-]+)" over SSE and streams a task of agent "([\w/-]+)" over A2A, each with key "(\w+)"$"#
)]
async fn live_reads(w: &mut Mesh, stream: String, durable: String, agent: String, key: String) {
    key_taken(w, &key).await;
    // each has something to read first, so that each is seen open before the key is revoked
    let posted = curl(
        w,
        &key,
        &["--data-binary", "first"],
        &format!("/v1/streams/{stream}/events"),
    );
    assert_eq!(posted.0, 200, "{}", posted.1);
    let durable = format!("/v1/stream/{durable}");
    let made = [
        "-X",
        "PUT",
        "-H",
        "Content-Type: text/plain",
        "--data-binary",
        "first",
    ];
    let made = curl(w, &key, &made, &durable);
    assert_eq!(made.0, 201, "{}", made.1);
    let rpc = |method: &str, params: serde_json::Value| {
        serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
            .to_string()
    };
    let a2a = format!("/a2a/{agent}");
    let message =
        serde_json::json!({"messageId": "m-live", "role": "ROLE_USER", "parts": [{"text": "go"}]});
    let send = rpc(
        "SendMessage",
        serde_json::json!({"message": message, "configuration": {"returnImmediately": true}}),
    );
    let head = [
        "-H",
        "A2A-Version: 1.0",
        "-H",
        "Content-Type: application/json",
    ];
    let sent = curl(
        w,
        &key,
        &[&head[..], &["--data-binary", &send]].concat(),
        &a2a,
    );
    let said: serde_json::Value = serde_json::from_str(&sent.1).unwrap_or_default();
    let task = said["result"]["task"]["id"].clone();
    assert!(sent.0 == 200 && task.is_string(), "{}", sent.1);
    let subscribe = rpc("SubscribeToTask", serde_json::json!({"id": task}));
    let reads = [
        (
            "the tail",
            vec![],
            format!("/v1/streams/{stream}/tail"),
            "data:",
        ),
        (
            "the SSE read",
            vec![],
            format!("{durable}?offset=-1&live=sse"),
            "event: data",
        ),
        (
            "the A2A stream",
            [&head[..], &["--data-binary", &subscribe]].concat(),
            a2a,
            "data:",
        ),
    ];
    for (i, (who, args, path, open)) in reads.into_iter().enumerate() {
        let out = w.root().join(format!("live-{i}.out"));
        let child = live(w, &key, &args, &path, &out);
        let deadline = Instant::now() + Duration::from_secs(20);
        while !std::fs::read_to_string(&out)
            .unwrap_or_default()
            .contains(open)
        {
            assert!(Instant::now() < deadline, "{who} is not open");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        w.client_tails.push((who.to_string(), child, out));
    }
}

#[then(
    regex = r"^each of the client's live reads ends within (\d+) seconds, the tail and the A2A stream saying the key is not taken$"
)]
async fn live_reads_end(w: &mut Mesh, secs: u64) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    for (who, child, out) in &mut w.client_tails {
        while child.try_wait().unwrap().is_none() {
            assert!(Instant::now() < deadline, "{who} is still open");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let said = std::fs::read_to_string(out).unwrap();
        let told = who == "the SSE read" || said.contains("not taken");
        assert!(told, "{who}: {said}");
    }
}

#[then(
    regex = r#"^the TypeScript SDK, the Python SDK and the CLI are each refused an append to stream "([\w/-]+)" with key "(\w+)", with that error$"#
)]
async fn appends_refused(w: &mut Mesh, stream: String, key: String) {
    let file = w.root().join("request.json");
    std::fs::write(&file, b"one more").unwrap();
    for who in CLIENTS {
        let args = ["append", &stream, file.to_str().unwrap()];
        let (ok, out, err) = ran(client(w, who, &key, &args));
        assert!(!ok && err.starts_with(refusal(who)), "{who}: {out}{err}");
    }
}

/// Each client appends a request of its own, and the CLI reads it back: where the client was
/// told it is stored (an epoch is nanoseconds since 1970, past what a float holds exactly)
/// is where it is.
#[then(
    regex = r#"^a request each client appends to stream "([\w/-]+)" with key "(\w+)" is read by the CLI at the writer, epoch and sequence that client was told$"#
)]
async fn appends_told(w: &mut Mesh, stream: String, key: String) {
    key_taken(w, &key).await;
    let file = w.root().join("request.json");
    let mut told = vec![];
    for who in CLIENTS {
        std::fs::write(&file, format!("{{\"from\":\"{who}\"}}")).unwrap();
        let (ok, out, err) = ran(client(
            w,
            who,
            &key,
            &["append", &stream, file.to_str().unwrap()],
        ));
        assert!(ok, "{who}: {out}{err}");
        let at: serde_json::Value = serde_json::from_str(out.trim()).unwrap();
        told.push((who, at));
    }
    let (ok, out, err) = ran(client(w, "the CLI", &key, &["read", &stream]));
    assert!(ok, "{err}");
    let events: Vec<serde_json::Value> = (out.lines())
        .flat_map(|l| {
            serde_json::from_str::<serde_json::Value>(l).unwrap()["events"]
                .as_array()
                .unwrap()
                .clone()
        })
        .collect();
    for (who, at) in told {
        let body = format!("{{\"from\":\"{who}\"}}");
        let read = events
            .iter()
            .find(|e| e["text"] == body.as_str())
            .expect("read back");
        let place =
            |v: &serde_json::Value| (v["writer"].clone(), v["epoch"].as_u64(), v["seq"].as_u64());
        assert!(place(read).1.is_some_and(|e| e > 1 << 53), "{read}");
        assert_eq!(
            place(&at),
            place(read),
            "{who} was told another place than it is read at"
        );
    }
}

/// The fenced blocks of a Markdown page: what follows the fence's backticks, and the text.
pub(crate) fn blocks(page: &str) -> Vec<(String, String)> {
    let (mut out, mut open) = (vec![], None::<(String, String)>);
    for line in page.lines() {
        match (line.strip_prefix("```"), &mut open) {
            (Some(_), Some(_)) => out.extend(open.take()),
            (Some(info), None) => open = Some((info.trim().to_string(), String::new())),
            (None, Some((_, text))) => *text += &format!("{line}\n"),
            (None, None) => {}
        }
    }
    out
}

/// docs/QUICKSTART.md is the test: every `sh`, `js` and `python` block of it is run as it
/// is printed, in the page's order, in a directory where the SDKs are where the page says
/// (`node_modules/icecore`, `PYTHONPATH`). A block must succeed; a `sh tail` block follows a
/// stream, so it must still be running once it has printed the session, and is then
/// interrupted. Every block after the first prints the first block's event (an owner's, `js
/// owned` and `python owned`, where its claim's events are); at the end the stream holds one
/// event from each section, in order. A fork (`js fork`, `python fork`, `sh fork`) says where its
/// own events go on.
#[then(regex = r#"^every command of the quickstart runs as it is printed, with key "(\w+)"$"#)]
async fn quickstart(w: &mut Mesh, key: String) {
    key_taken(w, &key).await;
    let page = std::fs::read_to_string(format!("{REPO}/docs/QUICKSTART.md")).unwrap();
    let dir = w.root().join("quickstart");
    std::fs::create_dir_all(dir.join("node_modules")).unwrap();
    let sdk = format!("{REPO}/clients/typescript");
    std::os::unix::fs::symlink(sdk, dir.join("node_modules/icecore")).unwrap();
    let run = |program: &str, args: &[&str]| {
        let mut c = Command::new(program);
        tenant_env(w, &mut c, &key);
        c.args(args)
            .current_dir(&dir)
            .env("PYTHONPATH", format!("{REPO}/clients/python"));
        c
    };
    let mut kinds = vec![];
    for (kind, text) in blocks(&page) {
        let said = match kind.as_str() {
            "sh" | "sh fork" => ran(run("sh", &["-e", "-c", &text])),
            "js" | "js owned" | "js fork" | "js journal" => {
                std::fs::write(dir.join("quickstart.mjs"), &text).unwrap();
                ran(run("node", &["quickstart.mjs"]))
            }
            "python" | "python owned" | "python fork" | "python journal" | "python agents" => {
                std::fs::write(dir.join("quickstart.py"), &text).unwrap();
                ran(run("python3", &["quickstart.py"]))
            }
            "sh tail" => {
                let out = dir.join("tail.out");
                let mut c = run("sh", &["-c", &format!("exec {text}")]);
                c.stdout(std::fs::File::create(&out).unwrap());
                let mut child = c.spawn().unwrap();
                let deadline = Instant::now() + Duration::from_secs(20);
                let printed = || std::fs::read_to_string(&out).unwrap();
                while !printed().contains("hello from curl") && Instant::now() < deadline {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                let open = child.try_wait().unwrap().is_none();
                let _ = child.kill();
                let _ = child.wait();
                (open, printed(), "it ended by itself".into())
            }
            _ => continue,
        };
        let (ok, out, err) = said;
        assert!(ok, "the quickstart's block\n{text}\nfailed: {err}\n{out}");
        // (every block after the first, which appends, shows the session; an owner's claims
        // a stream of its own, and says where its events are)
        let shown = match kind.split_once(' ').map(|k| k.1) {
            Some("owned") => out.contains("claimed at") && out.contains("next 2"),
            // (a fork of an owned session: its owner, whose events go on past the fork event)
            Some("fork") => out.contains(match kind.as_str() {
                "js fork" => "forked, next 4",
                "python fork" => "forked, next 3",
                _ => r#""next_seq":2"#,
            }),
            // (a journal run again returns what it recorded: the tool is not asked again)
            Some("journal") => out.contains("recorded") && !out.contains("never asked"),
            // (a second session, another process's, reads the history the first left)
            Some("agents") => {
                out.contains("popped {'role': 'assistant', 'content': 'hi'}")
                    && out.contains("history [{'role': 'user', 'content': 'hello'}]")
            }
            _ => kinds.is_empty() || out.contains("hello from curl"),
        };
        assert!(shown, "{text}\nprinted {out}");
        kinds.push(kind);
    }
    assert_eq!(
        kinds,
        [
            "sh",
            "sh",
            "sh tail",
            "sh",
            "sh tail",
            "js",
            "python",
            "js owned",
            "python owned",
            "js fork",
            "python fork",
            "sh fork",
            "js journal",
            "python journal",
            "python agents"
        ]
    );
    let (_, out, _) = ran(client(w, "the CLI", &key, &["read", "acme/hello"]));
    let got: Vec<String> = (bodies(&out).into_iter())
        .map(|b| String::from_utf8(b).unwrap())
        .collect();
    let from = ["curl", "the CLI", "TypeScript", "Python"];
    assert_eq!(got.len(), from.len(), "{got:?}");
    for (event, from) in got.iter().zip(from) {
        assert!(event.contains(&format!("hello from {from}")), "{event}");
    }
}

/// A file under the scenario's root that keeps what an owned-stream step learnt for the next:
/// a client's claim's epoch, or a stream's events acknowledged.
fn kept(w: &Mesh, what: &str) -> PathBuf {
    w.root()
        .join(format!("owned-{}", what.replace(['/', ' '], "-")))
}

#[when(
    regex = r#"^(the TypeScript SDK|the Python SDK) claims stream "([\w/-]+)" with key "(\w+)" and appends (\d+) (encoded )?requests?$"#
)]
async fn claims(w: &mut Mesh, who: String, stream: String, key: String, n: usize, encoded: String) {
    key_taken(w, &key).await;
    let files: Vec<String> = (0..n)
        .map(|i| {
            let f = w.root().join(format!("owned-request-{i}.json"));
            std::fs::write(&f, format!("{{\"by\":\"{who}\",\"call\":{i}}}")).unwrap();
            f.display().to_string()
        })
        .collect();
    let op = if encoded.is_empty() {
        "claim"
    } else {
        "claim-encoded"
    };
    let mut args = vec![op, stream.as_str()];
    args.extend(files.iter().map(String::as_str));
    let (ok, out, err) = ran(client(w, &who, &key, &args));
    assert!(ok, "{out}{err}");
    let said: Vec<serde_json::Value> = out
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    // the claim holds every event acknowledged before it, and its events take the next numbers
    let acked: u64 = std::fs::read_to_string(kept(w, &stream)).map_or(0, |s| s.parse().unwrap());
    assert_eq!(said[0]["next_seq"].as_u64(), Some(acked), "{out}");
    let epoch = said[0]["epoch"]
        .as_str()
        .expect("an epoch as its digits")
        .to_string();
    for (i, at) in said[1..].iter().enumerate() {
        assert_eq!(at["seq"].as_u64(), Some(acked + i as u64), "{out}");
        assert_eq!(at["epoch"].as_str(), Some(epoch.as_str()), "{out}");
    }
    assert_eq!(said.len(), n + 1, "{out}");
    std::fs::write(kept(w, &stream), (acked + n as u64).to_string()).unwrap();
    std::fs::write(kept(w, &who), epoch).unwrap();
}

#[then(
    regex = r#"^(the TypeScript SDK|the Python SDK)'s claim of stream "([\w/-]+)" is refused an append with key "(\w+)", as (fenced by (the TypeScript SDK|the Python SDK)'s claim|one to claim again)$"#
)]
async fn owned_refused(
    w: &mut Mesh,
    who: String,
    stream: String,
    key: String,
    why: String,
    newer: String,
) {
    let epoch = std::fs::read_to_string(kept(w, &who)).unwrap();
    let file = w.root().join("owned-late.json");
    std::fs::write(&file, "late").unwrap();
    let args = [
        "owned",
        stream.as_str(),
        epoch.as_str(),
        file.to_str().unwrap(),
    ];
    let (ok, out, err) = ran(client(w, &who, &key, &args));
    assert!(!ok, "{out}{err}");
    let want = match newer.is_empty() {
        true => "error: Reclaim 409".to_string(),
        false => format!(
            "error: Fenced 409 {}",
            std::fs::read_to_string(kept(w, &newer)).unwrap()
        ),
    };
    assert_eq!(err.trim(), want, "{why}: {out}");
}

/// The chat's answer `produce.mjs` streams, `c0 c1 c2 ...`, from its first `n` chunks.
fn chat_answer(n: usize) -> String {
    (0..n).map(|i| format!("c{i} ")).collect()
}

#[when(
    regex = r#"^the TypeScript SDK streams chat "(\w+)" through resumable-stream with key "(\w+)", and its process is killed after (\d+) chunks$"#
)]
async fn chat_killed(w: &mut Mesh, chat: String, key: String, n: usize) {
    let mut c = Command::new("node");
    c.arg(format!("{REPO}/clients/typescript/test/produce.mjs"))
        .arg(&chat)
        .stdout(Stdio::null());
    tenant_env(w, &mut c, &key);
    let mut producer = c.spawn().expect("node");
    // its stream holds a first event and then one a chunk (read as the tenant does)
    let path = format!("/v1/streams/acme/chat/{chat}/events?max_bytes=1000000");
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (_, said) = curl(w, &key, &[], &path);
        let page: serde_json::Value = serde_json::from_str(&said).unwrap_or_default();
        if page["events"].as_array().is_some_and(|e| e.len() > n) {
            break;
        }
        assert!(Instant::now() < deadline, "{n} chunks not streamed: {said}");
        assert!(producer.try_wait().unwrap().is_none(), "the producer ended");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    producer.kill().unwrap();
    producer.wait().unwrap();
}

#[then(
    regex = r#"^another process resumes chat "(\w+)" with key "(\w+)" from character (\d+), and once a third stops it has every chunk streamed, in order, past (\d+)$"#
)]
async fn chat_resumed(w: &mut Mesh, chat: String, key: String, skip: usize, n: usize) {
    use std::io::BufRead;
    let skip_s = skip.to_string();
    let mut resume = client(w, "the TypeScript SDK", &key, &["resume", &chat, &skip_s]);
    let mut reader = resume.stdout(Stdio::piped()).spawn().expect("node");
    let mut out = std::io::BufReader::new(reader.stdout.take().unwrap()).lines();
    // (stopped only once it reads: a stop before would leave it nothing to resume)
    let first = tokio::task::block_in_place(|| out.next()).unwrap().unwrap();
    assert_eq!(first, "resumed");
    let (ok, _, said) = ran(client(w, "the TypeScript SDK", &key, &["stop", &chat]));
    assert!(ok, "{said}");
    let text = tokio::task::block_in_place(|| out.next()).unwrap().unwrap();
    assert!(reader.wait().unwrap().success());
    let text: String = serde_json::from_str(&text).unwrap();
    // the producer's chunks, each once and in order, at least `n` of them, less `skip` characters
    let chunks = (text.len() + skip) / 3;
    let all = chat_answer(chunks + 2);
    let whole = (0..chunks + 2)
        .map(chat_answer)
        .find(|a| a.len() == text.len() + skip);
    let whole = whole.unwrap_or_else(|| panic!("not the producer's chunks: {text:?} ({all:?})"));
    assert_eq!(&whole[skip..], text);
    assert!(whole.split(' ').count() > n, "{whole:?}");
}

#[then(regex = r#"^the TypeScript SDK says chat "(\w+)" has ended, with key "(\w+)"$"#)]
async fn chat_ended(w: &mut Mesh, chat: String, key: String) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (ok, out, said) = ran(client(w, "the TypeScript SDK", &key, &["has", &chat]));
        assert!(ok, "{said}");
        if out.trim() == "\"DONE\"" {
            return;
        }
        assert!(Instant::now() < deadline, "{out}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A replica of an agent (`drive.* journal`): its process, killed with the scenario, its
/// standard input and output, and what it printed: its claim's epoch, then each step's line.
pub struct Replica {
    child: Child,
    input: std::process::ChildStdin,
    output: std::io::BufReader<std::process::ChildStdout>,
    epoch: String,
    said: Vec<serde_json::Value>,
}

impl Drop for Replica {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Replica {
    /// Its next line of output, as JSON.
    fn line(&mut self) -> serde_json::Value {
        use std::io::BufRead;
        let mut line = String::new();
        self.output.read_line(&mut line).unwrap();
        serde_json::from_str(&line).unwrap_or_else(|e| panic!("{e}: {line:?}"))
    }

    /// Runs step `id`: what it printed for it.
    fn step(&mut self, id: &str) -> serde_json::Value {
        use std::io::Write;
        writeln!(self.input, "{id}").unwrap();
        let said = self.line();
        self.said.push(said.clone());
        said
    }
}

/// The steps a step names: `"a"`, `"a" and "b"`, `"a", "b" and "c"`.
fn named(steps: &str) -> Vec<String> {
    steps
        .split('"')
        .skip(1)
        .step_by(2)
        .map(String::from)
        .collect()
}

/// The tools the scenario's replicas ran, a `<replica> <step>` a line.
fn effects(w: &Mesh) -> Vec<String> {
    let file = w.root().join("effects");
    let text = std::fs::read_to_string(file).unwrap_or_default();
    text.lines().map(String::from).collect()
}

#[when(
    regex = r#"^replica "(\w+)" of (?:an|the) agent, by (the TypeScript SDK|the Python SDK), takes session "([\w/-]+)" with key "(\w+)" and runs steps ((?:"[\w-]+"(?:, | and )?)+)$"#
)]
async fn replica_runs(
    w: &mut Mesh,
    name: String,
    who: String,
    session: String,
    key: String,
    steps: String,
) {
    key_taken(w, &key).await;
    let mut c = client(w, &who, &key, &["journal", &session]);
    c.env("ICECORE_REPLICA", &name)
        .env("ICECORE_EFFECTS", w.root().join("effects"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped());
    let mut child = c.spawn().expect("the replica runs");
    let (input, output) = (child.stdin.take().unwrap(), child.stdout.take().unwrap());
    let mut r = Replica {
        child,
        input,
        output: std::io::BufReader::new(output),
        epoch: String::new(),
        said: vec![],
    };
    r.epoch = r.line()["epoch"]
        .as_str()
        .expect("its claim's epoch")
        .to_string();
    for id in named(&steps) {
        let said = r.step(&id);
        assert_eq!(said["step"].as_str(), Some(id.as_str()), "{said}");
        assert!(
            said.get("result").is_some(),
            "replica {name}'s step {id}: {said}"
        );
    }
    w.replicas.insert(name, r);
}

#[then(
    regex = r#"^replica "(\w+)" is refused its step "([\w-]+)" as fenced by replica "(\w+)"'s claim, its tool having run$"#
)]
async fn replica_fenced(w: &mut Mesh, zombie: String, id: String, live: String) {
    let newer = w.replicas[&live].epoch.clone();
    let said = w.replicas.get_mut(&zombie).unwrap().step(&id);
    assert_eq!(
        said["error"].as_str(),
        Some(format!("Fenced 409 {newer}").as_str()),
        "{said}"
    );
    assert!(
        effects(w).contains(&format!("{zombie} {id}")),
        "{:?}",
        effects(w)
    );
}

#[then(
    regex = r#"^replica "(\w+)" was given replica "(\w+)"'s results for steps ((?:"[\w-]+"(?:, | and )?)+) without running them$"#
)]
async fn replica_given(w: &mut Mesh, replica: String, other: String, steps: String) {
    let ran = effects(w);
    for id in named(&steps) {
        let said = w.replicas[&replica]
            .said
            .iter()
            .find(|s| s["step"] == id.as_str());
        let said = said.unwrap_or_else(|| panic!("replica {replica} ran no step {id}"));
        assert_eq!(
            said["result"]["by"].as_str(),
            Some(other.as_str()),
            "{said}"
        );
        assert!(!ran.contains(&format!("{replica} {id}")), "{ran:?}");
    }
}

#[then(
    regex = r#"^session "([\w/-]+)" records steps ((?:"[\w-]+"(?:, | and )?)+) once each, "([\w-]+)" as replica "(\w+)"'s$"#
)]
async fn session_records(w: &mut Mesh, session: String, steps: String, last: String, by: String) {
    let key = w.keys.keys().next().unwrap().clone();
    let (ok, out, err) = ran(client(
        w,
        "the Python SDK",
        &key,
        &["journal-log", &session],
    ));
    assert!(ok, "{out}{err}");
    let log: Vec<serde_json::Value> = out
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let recorded: Vec<&str> = log.iter().map(|e| e["step"].as_str().unwrap()).collect();
    assert_eq!(recorded, named(&steps), "{out}");
    let entry = log.iter().find(|e| e["step"] == last.as_str()).unwrap();
    assert_eq!(entry["result"]["by"].as_str(), Some(by.as_str()), "{out}");
}

#[when(
    regex = r#"^agent "(\w+)", (?:an OpenAI Agents SDK Runner on a Icecore session, )?runs turns? ((?:"[\w -]+"(?:, | and )?)+) in session "([\w/-]+)" with key "(\w+)"$"#
)]
async fn agent_runs(w: &mut Mesh, name: String, turns: String, session: String, key: String) {
    key_taken(w, &key).await;
    let mut c = client(w, "the Python SDK", &key, &["agent", &session]);
    c.env("ICECORE_HOLD", w.root().join(format!("hold-{name}")))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped());
    let mut child = c.spawn().expect("the agent runs");
    let (input, output) = (child.stdin.take().unwrap(), child.stdout.take().unwrap());
    let mut r = Replica {
        child,
        input,
        output: std::io::BufReader::new(output),
        epoch: String::new(),
        said: vec![],
    };
    assert_eq!(r.line()["session"].as_str(), Some(session.as_str()));
    for turn in named(&turns) {
        let said = r.step(&turn);
        assert!(
            said.get("reply").is_some(),
            "agent {name}'s turn {turn}: {said}"
        );
        r.epoch = said["epoch"].as_str().unwrap().to_string();
    }
    w.replicas.insert(name, r);
}

#[when(regex = r#"^agent "(\w+)"'s process is killed$"#)]
async fn agent_killed(w: &mut Mesh, name: String) {
    w.replicas.remove(&name).expect("the agent runs");
}

#[then(regex = r#"^agent "(\w+)" was answered "([^"]+)"$"#)]
async fn agent_answered(w: &mut Mesh, name: String, reply: String) {
    let said = w.replicas[&name].said.last().unwrap();
    assert_eq!(said["reply"].as_str(), Some(reply.as_str()), "{said}");
}

#[then(
    regex = r#"^agent "(\w+)" is refused its turn "([\w -]+)" as fenced by agent "(\w+)"'s session$"#
)]
async fn agent_fenced(w: &mut Mesh, zombie: String, turn: String, live: String) {
    let newer = w.replicas[&live].epoch.clone();
    let said = w.replicas.get_mut(&zombie).unwrap().step(&turn);
    assert_eq!(
        said["error"].as_str(),
        Some(format!("Fenced 409 {newer}").as_str()),
        "{said}"
    );
}

#[when(regex = r#"^agent "(\w+)" starts turn "([\w :-]+)", its model waiting$"#)]
async fn agent_starts(w: &mut Mesh, name: String, turn: String) {
    use std::io::Write;
    let r = w.replicas.get_mut(&name).expect("the agent runs");
    writeln!(r.input, "{turn}").unwrap();
}

#[when(regex = r#"^agent "(\w+)"'s model answers$"#)]
async fn agent_model_answers(w: &mut Mesh, name: String) {
    std::fs::write(w.root().join(format!("hold-{name}")), "").unwrap();
    let r = w.replicas.get_mut(&name).expect("the agent runs");
    let said = r.line();
    r.said.push(said);
}

#[then(
    regex = r#"^a transcript view of session "([\w/-]+)" with key "(\w+)" begins with turn "([\w -]+)"$"#
)]
async fn transcript_view(w: &mut Mesh, session: String, key: String, turn: String) {
    let (ok, out, err) = ran(client(w, "the Python SDK", &key, &["history", &session]));
    assert!(ok, "{out}{err}");
    let items: Vec<serde_json::Value> = serde_json::from_str(&out).unwrap();
    assert_eq!(items[0]["content"].as_str(), Some(turn.as_str()), "{out}");
}
