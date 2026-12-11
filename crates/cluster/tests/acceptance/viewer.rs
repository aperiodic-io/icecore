//! The viewer, share links and CORS (features/viewer.feature): a page with a share link and
//! no token follows one stream through the service's gateway, with `curl` as the browser.

use super::*;
use std::collections::HashMap;

/// The links a scenario's tenants gave, by name; and the page following a stream, if one is:
/// its `curl`, the file it writes what it got to, and its origin.
#[derive(Debug, Default)]
pub struct Viewer {
    pub links: HashMap<String, String>,
    page: Option<(std::process::Child, std::path::PathBuf, String)>,
}

impl Drop for Viewer {
    fn drop(&mut self) {
        if let Some((mut c, _, _)) = self.page.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

/// The events of the pages of server-sent events or a read's answer in `got`.
fn events(got: &str) -> usize {
    let pages = got.lines().filter_map(|l| {
        let page = l.strip_prefix("data:").unwrap_or(l);
        serde_json::from_str::<serde_json::Value>(page).ok()
    });
    pages
        .map(|p| p["events"].as_array().map_or(0, Vec::len))
        .sum()
}

/// Whether the head in `got` lets a page of `origin` read the answer.
fn allows(got: &str, origin: &str) -> bool {
    got.lines()
        .any(|l| l.eq_ignore_ascii_case(&format!("access-control-allow-origin: {origin}")))
}

#[given(
    regex = r#"^the service's gateway where tenant "(\w+)" holds a token for "([\w/]+)", giving share links and answering pages from "([^"]+)"$"#
)]
async fn gateway_with_shares(w: &mut Mesh, tenant: String, prefix: String, origin: String) {
    let tokens = serde_json::json!([{"token": format!("tok-{tenant}"), "prefixes": [prefix]}]);
    gateway_sharing(w, tokens, origin).await;
}

/// The tenants are the control plane's: who comes is a key's to say.
#[given(
    regex = r#"^the service's gateway with no tenant's token of its own, giving share links and answering pages from "([^"]+)"$"#
)]
async fn gateway_with_shares_for_keys(w: &mut Mesh, origin: String) {
    gateway_sharing(w, serde_json::json!([]), origin).await;
}

async fn gateway_sharing(w: &mut Mesh, tokens: serde_json::Value, origin: String) {
    w.gateway_port = NEXT_PORT.fetch_add(2, Ordering::Relaxed);
    w.http_port = Some(w.gateway_port + 1);
    let cfg = serde_json::json!({
        "listen_tcp": format!("127.0.0.1:{}", w.gateway_port),
        "listen_http": format!("127.0.0.1:{}", w.gateway_port + 1),
        "nodes": w.addrs.iter().map(|a| a.to_string()).collect::<Vec<_>>(),
        "node_token": w.token,
        "tokens": tokens,
        "share_secret": "a secret of the operator's, 32 bytes or more",
        "cors_origins": [origin],
    });
    let file = w.root().join("gateway.json");
    std::fs::write(file, serde_json::to_vec_pretty(&cfg).unwrap()).unwrap();
    w.start_gateway().await;
}

#[when(
    regex = r#"^(?:tenant|key) "(\w+)" shares stream "([\w/-]+)" for (\d+) seconds as link "(\w+)"$"#
)]
async fn shares(w: &mut Mesh, tenant: String, stream: String, ttl: u64, link: String) {
    let path = format!("/v1/streams/{stream}/share?ttl_s={ttl}");
    let (status, said) = curl(w, &tenant, &["-X", "POST"], &path);
    assert_eq!(status, 200, "{said}");
    let at: serde_json::Value = serde_json::from_str(&said).unwrap();
    w.viewer
        .links
        .insert(link, at["share"].as_str().unwrap().into());
}

#[then(regex = r#"^a page from "([^"]+)" loads the viewer$"#)]
async fn loads_viewer(w: &mut Mesh, origin: String) {
    let o = format!("Origin: {origin}");
    let (status, got) = curl(w, "", &["-D", "-", "-H", &o], "/ui");
    assert_eq!(status, 200, "{got}");
    assert!(
        got.to_ascii_lowercase().contains("content-type: text/html"),
        "{got}"
    );
    assert!(got.contains("<title>Icecore viewer</title>"), "{got}");
}

#[when(regex = r#"^a page from "([^"]+)" follows stream "([\w/-]+)" with link "(\w+)"$"#)]
async fn follows(w: &mut Mesh, origin: String, stream: String, link: String) {
    let url = format!(
        "http://127.0.0.1:{}/v1/streams/{stream}/tail?share={}",
        w.http_port.unwrap(),
        w.viewer.links[&link]
    );
    let file = w.root().join("page.txt");
    let child = Command::new("curl")
        .args(["-sS", "-N", "--max-time", "60", "-D", "-", "-H"])
        .arg(format!("Origin: {origin}"))
        .arg(url)
        .stdout(std::fs::File::create(&file).unwrap())
        .stderr(Stdio::null())
        .spawn()
        .expect("curl");
    w.viewer.page = Some((child, file, origin));
}

#[then(
    regex = r#"^the page has (\d+) events of stream "([\w/-]+)", and the gateway allowed its origin$"#
)]
async fn page_has(w: &mut Mesh, n: usize, _stream: String) {
    let (mut child, file, origin) = w.viewer.page.take().expect("a page follows a stream");
    let deadline = Instant::now() + Duration::from_secs(30);
    let got = loop {
        let got = std::fs::read_to_string(&file).unwrap_or_default();
        if events(&got) >= n {
            break got;
        }
        assert!(Instant::now() < deadline, "{got}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let _ = child.kill();
    let _ = child.wait();
    assert_eq!(events(&got), n, "{got}");
    assert!(allows(&got, &origin), "{got}");
}

#[then(
    regex = r#"^a page from "([^"]+)" reads (\d+) events of stream "([\w/-]+)" with link "(\w+)"$"#
)]
async fn page_reads(w: &mut Mesh, origin: String, n: usize, stream: String, link: String) {
    let (o, path) = (
        format!("Origin: {origin}"),
        format!(
            "/v1/streams/{stream}/events?share={}",
            w.viewer.links[&link]
        ),
    );
    let (status, got) = curl(w, "", &["-D", "-", "-H", &o], &path);
    assert_eq!(status, 200, "{got}");
    assert_eq!(events(&got), n, "{got}");
    assert!(allows(&got, &origin), "{got}");
}

#[then(
    regex = r#"^a page reads the digest of (\d+) events of stream "([\w/-]+)" with link "(\w+)"$"#
)]
async fn page_digest(w: &mut Mesh, n: u64, stream: String, link: String) {
    let path = format!(
        "/v1/streams/{stream}/digest?share={}",
        w.viewer.links[&link]
    );
    let (status, said) = curl(w, "", &[], &path);
    assert_eq!(status, 200, "{said}");
    let d: serde_json::Value = serde_json::from_str(&said).unwrap();
    let events: u64 = (d["logs"].as_array().unwrap().iter())
        .map(|l| l["events"].as_u64().unwrap())
        .sum();
    assert_eq!(events, n, "{said}");
}

#[then(
    regex = r#"^link "(\w+)" is refused (\d+) (reading|tailing|digesting|posting to|deleting|claiming|sharing) stream "([\w/-]+)"$"#
)]
async fn link_refused(w: &mut Mesh, link: String, status: u16, what: String, stream: String) {
    let share = format!("share={}", w.viewer.links[&link]);
    let (method, path) = match what.as_str() {
        "reading" => ("GET", format!("/v1/streams/{stream}/events?{share}")),
        "tailing" => ("GET", format!("/v1/streams/{stream}/tail?{share}")),
        "digesting" => ("GET", format!("/v1/streams/{stream}/digest?{share}")),
        "posting to" => ("POST", format!("/v1/streams/{stream}/events?{share}")),
        "deleting" => ("DELETE", format!("/v1/streams/{stream}?{share}")),
        "claiming" => ("POST", format!("/v1/streams/{stream}/claim?{share}")),
        _ => ("POST", format!("/v1/streams/{stream}/share?{share}")),
    };
    let (got, said) = curl(w, "", &["-X", method, "--data-binary", "x"], &path);
    assert_eq!(got, status, "{what} {stream}: {said}");
}

#[then(regex = r#"^link "(\w+)" shows nothing of key "(\w+)"'s secret$"#)]
async fn link_shows_no_key(w: &mut Mesh, link: String, key: String) {
    let (link, token) = (&w.viewer.links[&link], &w.keys[&key]);
    let secret = token.rsplit('_').next().unwrap();
    assert!(
        !link.contains(secret) && !link.contains(token.as_str()),
        "{link}"
    );
    // (nor do its claims, which whoever holds the link reads (signed, not encrypted): the key
    // by its tenant, id and the SHA-256 of its secret alone)
    let cfg: serde_json::Value =
        serde_json::from_slice(&std::fs::read(w.root().join("gateway.json")).unwrap()).unwrap();
    let share_secret = cfg["share_secret"].as_str().unwrap().as_bytes();
    let claims = claims_of(share_secret, link);
    assert!(
        !claims.contains(secret) && claims.contains(&format!("\"k\":\"{key}\"")),
        "{claims}"
    );
}

/// The claims of a link the gateway gave, as JSON text.
fn claims_of(secret: &[u8], link: &str) -> String {
    let claims = icecore_gateway::share::verify(secret, link, 0).expect("a link the gateway gave");
    serde_json::to_string(&claims).unwrap()
}

#[when(regex = r"^the operator gives the gateway a new share_secret and restarts it$")]
async fn new_share_secret(w: &mut Mesh) {
    let file = w.root().join("gateway.json");
    let mut cfg: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    cfg["share_secret"] = "the operator's new secret, 32 bytes or more".into();
    std::fs::write(&file, serde_json::to_vec_pretty(&cfg).unwrap()).unwrap();
    if let Some(mut c) = w.gateway.lock().unwrap().take() {
        let _ = c.kill();
        let _ = c.wait();
    }
    w.start_gateway().await;
}

#[then(regex = r#"^the page's tail of (\d+) events ends, saying why, within (\d+) seconds$"#)]
async fn page_tail_ends(w: &mut Mesh, n: usize, secs: u64) {
    let (mut child, file, _) = w.viewer.page.take().expect("a page follows a stream");
    let deadline = Instant::now() + Duration::from_secs(secs);
    // (curl ends when the gateway ends the stream)
    while child.try_wait().unwrap().is_none() {
        assert!(
            Instant::now() < deadline,
            "the tail went on: {}",
            std::fs::read_to_string(&file).unwrap_or_default()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let got = std::fs::read_to_string(&file).unwrap();
    assert_eq!(events(&got), n, "{got}");
    assert!(got.contains("event: error"), "{got}");
}

#[then(
    regex = r#"^a preflight from "([^"]+)" is answered (\d+)(, allowing that origin|, allowing no origin)$"#
)]
async fn preflight(w: &mut Mesh, origin: String, status: u16, allowing: String) {
    let o = format!("Origin: {origin}");
    let args = [
        "-X",
        "OPTIONS",
        "-D",
        "-",
        "-H",
        &o,
        "-H",
        "Access-Control-Request-Method: GET",
        "-H",
        "Access-Control-Request-Headers: authorization",
    ];
    let (got, said) = curl(w, "", &args, "/v1/streams/acme/session-1/tail");
    assert_eq!(got, status, "{said}");
    assert_eq!(allows(&said, &origin), allowing.contains("that"), "{said}");
    if got == 204 {
        assert!(
            said.to_ascii_lowercase()
                .contains("access-control-allow-headers: authorization"),
            "{said}"
        );
    }
}
