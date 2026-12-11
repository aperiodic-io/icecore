//! `icecore-gateway dev` (features/dev.feature): the developer's one command, run as they run
//! it, in a directory of its own, and reached with `curl` and what it printed.

use super::*;
use clients::{blocks, ran};

/// The developer's run: a directory for it (it runs in `run`, its output beside), the port its door was given, and what the
/// last start printed (the URL and the key) or, if it refused, said.
#[derive(Debug, Default)]
pub struct Dev {
    cwd: Option<tempfile::TempDir>,
    args: Vec<String>,
    url: String,
    key: String,
    before: String,
    banner: String,
    refused: Option<String>,
}

impl Mesh {
    /// Starts `icecore-gateway dev` in the run's directory, and waits until it printed its
    /// key or ended.
    async fn start_dev(&mut self) {
        let root = self.dev.cwd.as_ref().unwrap().path();
        let (cwd, out, err) = (root.join("run"), root.join("out"), root.join("err"));
        let child = Command::new(gateway_bin())
            .arg("dev")
            .args(&self.dev.args)
            .current_dir(&cwd)
            .env("RUST_LOG", "warn")
            .env("RUST_BACKTRACE", "0")
            .stdout(std::fs::File::create(&out).unwrap())
            .stderr(std::fs::File::create(&err).unwrap())
            .spawn()
            .expect("spawn icecore-gateway dev");
        *self.gateway.lock().unwrap() = Some(child);
        let deadline = Instant::now() + Duration::from_secs(30);
        let printed = || std::fs::read_to_string(&out).unwrap();
        self.dev.refused = None;
        loop {
            let text = printed();
            let line =
                |var: &str| (text.lines()).find_map(|l| l.strip_prefix(&format!("export {var}=")));
            if let (Some(url), Some(key)) = (line("ICECORE_URL"), line("ICECORE_KEY")) {
                (self.dev.url, self.dev.key) = (url.into(), key.into());
                self.dev.banner = text.clone();
                return;
            }
            let ended = (self.gateway.lock().unwrap().as_mut()).map(|c| c.try_wait().unwrap());
            if ended.flatten().is_some() {
                self.dev.refused = Some(std::fs::read_to_string(&err).unwrap());
                return;
            }
            assert!(
                Instant::now() < deadline,
                "icecore-gateway dev printed {text}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

#[when(
    regex = r#"^the developer runs "icecore-gateway dev( --listen)?"(?: on address ([\d.]+))? in an empty directory$"#
)]
async fn runs(w: &mut Mesh, listen: String, ip: String) {
    let port = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
    let ip = if ip.is_empty() {
        "127.0.0.1".into()
    } else {
        ip
    };
    w.dev.args = vec!["--http".into(), format!("{ip}:{port}")];
    if !listen.is_empty() {
        w.dev.args.push("--listen".into());
    }
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("run")).unwrap();
    w.dev.cwd = Some(root);
    w.start_dev().await;
}

#[when(
    regex = r#"^the developer's "icecore-gateway dev" is killed and run again in the same directory$"#
)]
async fn killed_and_run_again(w: &mut Mesh) {
    if let Some(mut c) = w.gateway.lock().unwrap().take() {
        c.kill().unwrap();
        c.wait().unwrap();
    }
    w.dev.before = std::mem::take(&mut w.dev.key);
    w.start_dev().await;
}

#[then(
    regex = r#"^it prints the door's URL on a loopback address, a key for the streams under "([\w/]+)" and the viewer's link$"#
)]
async fn prints(w: &mut Mesh, prefix: String) {
    let d = &w.dev;
    assert_eq!(d.refused, None);
    assert_eq!(
        format!("--http {}", d.url.strip_prefix("http://").unwrap()),
        d.args.join(" ")
    );
    assert!(d.key.starts_with("dev_"), "{}", d.banner);
    assert!(
        d.banner.contains(&format!("streams under {prefix}")),
        "{}",
        d.banner
    );
    assert!(d.banner.contains(&format!("{}/ui", d.url)), "{}", d.banner);
}

#[then("it prints the same key as before")]
async fn same_key(w: &mut Mesh) {
    assert_eq!(w.dev.refused, None);
    assert_eq!(w.dev.key, w.dev.before);
}

#[then(regex = r#"^it refuses to start, saying "(.+)", having written nothing$"#)]
async fn refuses(w: &mut Mesh, said: String) {
    let why = w.dev.refused.clone().expect("it ended");
    assert!(why.contains(&said), "{why}");
    let cwd = w.dev.cwd.as_ref().unwrap().path().join("run");
    assert_eq!(std::fs::read_dir(cwd).unwrap().count(), 0);
}

#[then("nothing listens on the port")]
async fn nothing_listens(w: &mut Mesh) {
    let port = w.dev.args[1].rsplit(':').next().unwrap();
    assert!(std::net::TcpStream::connect(format!("127.0.0.1:{port}")).is_err());
}

/// `curl` with the printed URL and key in the environment, as the quickstart's blocks run.
fn sh(w: &Mesh, script: &str) -> Command {
    let mut c = Command::new("sh");
    c.args(["-e", "-c", script])
        .env("ICECORE_URL", &w.dev.url)
        .env("ICECORE_KEY", &w.dev.key);
    c
}

/// docs/QUICKSTART.md's `sh dev` and `js dev` blocks (the documentation site's quickstart
/// copies them), run as printed, in order, against the run: each succeeds, and each after the
/// first (which appends) prints the first one's event. A `js dev` block runs where the
/// TypeScript SDK is `node_modules/icecore`, as the page says.
#[then("every dev block of the quickstart runs as it is printed, against what it printed")]
async fn quickstart(w: &mut Mesh) {
    let page = std::fs::read_to_string(format!("{}/docs/QUICKSTART.md", clients::REPO)).unwrap();
    let dev: Vec<(String, String)> = (blocks(&page).into_iter())
        .filter(|b| b.0 == "sh dev" || b.0 == "js dev")
        .collect();
    let kinds: Vec<&str> = dev.iter().map(|b| b.0.as_str()).collect();
    assert!(
        kinds.iter().filter(|k| **k == "sh dev").count() >= 2 && kinds.contains(&"js dev"),
        "{kinds:?}"
    );
    let js = w.dev.cwd.as_ref().unwrap().path().join("js");
    std::fs::create_dir_all(js.join("node_modules")).unwrap();
    let sdk = format!("{}/clients/typescript", clients::REPO);
    std::os::unix::fs::symlink(sdk, js.join("node_modules/icecore")).unwrap();
    for (i, (kind, text)) in dev.iter().enumerate() {
        let c = match kind.as_str() {
            "js dev" => {
                std::fs::write(js.join("quickstart.mjs"), text).unwrap();
                let mut c = sh(w, "node quickstart.mjs");
                c.current_dir(&js);
                c
            }
            _ => sh(w, text),
        };
        let (ok, out, err) = ran(c);
        assert!(ok, "the quickstart's block\n{text}\nfailed: {err}\n{out}");
        assert!(
            i == 0 || out.contains("hello from dev"),
            "{text}\nprinted {out}"
        );
    }
}

#[when(
    regex = r#"^a client with no SDK appends (\d+) events to stream "([\w/-]+)" with the printed key$"#
)]
#[then(
    regex = r#"^a client with no SDK appends (\d+) events to stream "([\w/-]+)" with the printed key$"#
)]
async fn appends(w: &mut Mesh, n: usize, stream: String) {
    assert_eq!(w.dev.refused, None);
    for i in 0..n {
        let script = format!(
            r#"curl -sSf -X POST "$ICECORE_URL/v1/streams/{stream}/events" -H "Authorization: Bearer $ICECORE_KEY" --data-binary 'event {i}'"#
        );
        let (ok, out, err) = ran(sh(w, &script));
        assert!(ok, "{out}{err}");
    }
}

#[then(
    regex = r#"^a client with no SDK reads the (\d+) events from stream "([\w/-]+)" with the printed key$"#
)]
async fn reads(w: &mut Mesh, n: usize, stream: String) {
    let script = format!(
        r#"curl -sSf "$ICECORE_URL/v1/streams/{stream}/events" -H "Authorization: Bearer $ICECORE_KEY""#
    );
    let (ok, out, err) = ran(sh(w, &script));
    assert!(ok, "{out}{err}");
    let page: serde_json::Value = serde_json::from_str(&out).unwrap();
    let got: Vec<&str> = (page["events"].as_array().unwrap().iter())
        .map(|e| e["text"].as_str().unwrap())
        .collect();
    let want: Vec<String> = (0..n).map(|i| format!("event {i}")).collect();
    assert_eq!(got, want);
}

#[then(
    regex = r#"^the HTTP door answers (\d+) to a read of stream "([\w/-]+)" with the printed key$"#
)]
async fn answers(w: &mut Mesh, status: String, stream: String) {
    let script = format!(
        r#"curl -sS -o /dev/null -w '%{{http_code}}' "$ICECORE_URL/v1/streams/{stream}/events" -H "Authorization: Bearer $ICECORE_KEY""#
    );
    let (ok, out, err) = ran(sh(w, &script));
    assert!(ok, "{err}");
    assert_eq!(out, status);
}
