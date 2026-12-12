//! `icecore-gateway dev` (docs/QUICKSTART.md, "On your machine"): a Community node and the HTTP
//! door in one process, with no config. The node keeps its data under `./.icecore/node` and
//! listens on a loopback port of its own; the door listens on `127.0.0.1:8080`, and a
//! non-loopback address only with `--listen`. One token reaches the streams under `dev/`: the
//! first run makes it and keeps it in `./.icecore/token`, so a restart serves the same clients.
use anyhow::{Context, Result};
use icecore_gateway::Config;
use icecore_node::node::{LocalNode, NodeConfig, TokenConfig, copies_of, private_dir, private_file};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

/// Where a dev run keeps its data, under the directory it runs in.
pub const DIR: &str = ".icecore";
/// The streams the dev token reaches.
pub const PREFIX: &str = "dev/";

/// Whether the door may listen at `http`: on a loopback address, or anywhere with `--listen`.
/// Anything else serves the token's streams to whoever reaches the machine, and is refused.
pub fn allowed(http: SocketAddr, listen: bool) -> Result<()> {
    anyhow::ensure!(
        listen || http.ip().is_loopback(),
        "{http} is not a loopback address: whoever reaches it with the token reads and writes \
         its streams. Add --listen to serve beyond this machine"
    );
    Ok(())
}

/// The node's config and the door's for a dev run under `dir`: the door at `http` holding
/// `token` for `PREFIX`, the node at `node` (a loopback port) holding `node_token`.
pub fn configs(
    dir: &Path,
    http: SocketAddr,
    node: SocketAddr,
    token: &str,
    node_token: &str,
) -> (NodeConfig, Config) {
    let mut n = NodeConfig::single(0, "dev", dir.join("node"), node_token.into());
    n.listen_tcp = Some(node);
    // (Community's one copy whatever this build's features: a workspace build's are Enterprise's)
    n.target_copies = copies_of(1);
    // (not the default 1 GiB, zero-filled at the first start and again for the spare)
    n.segment_size = 64 << 20;
    let cors: &[&str] = if http.ip().is_loopback() { &["*"] } else { &[] };
    let gw = serde_json::json!({
        "listen_http": http,
        "nodes": [format!("tcp://{node}")],
        "node_token": node_token,
        "tokens": [TokenConfig {
            token: token.into(),
            prefixes: vec![PREFIX.into()],
            read: true,
            write: true,
            append_bytes_per_s: None,
        }],
        "cors_origins": cors,
    });
    let gw = serde_json::from_value(gw).expect("a gateway's config");
    (n, gw)
}

/// The dev token under `dir`: the one a run before made, else a new one, kept owner-only.
pub fn token(dir: &Path) -> Result<String> {
    let file = dir.join("token");
    private_dir(dir).with_context(|| format!("make {}", dir.display()))?;
    if let Ok(kept) = std::fs::read_to_string(&file) {
        return Ok(kept.trim().into());
    }
    let made = format!("dev_{:032x}", rand::random::<u128>());
    private_file(&file, made.as_bytes())?;
    Ok(made)
}

/// A dev run: its node, where its door listens, and the token.
pub struct Dev {
    pub node: Arc<LocalNode>,
    pub http: SocketAddr,
    pub token: String,
}

/// Starts a dev run under `dir` with its door at `http` (`listen`: anywhere, else loopback
/// alone). Nothing is written before the address is allowed.
pub async fn start(dir: &Path, http: SocketAddr, listen: bool) -> Result<Dev> {
    allowed(http, listen)?;
    let token = token(dir)?;
    // the node's port, held while the node binds it (`icecore_node::test_util::reserve`)
    let held = tokio::net::TcpSocket::new_v4()?;
    held.set_reuseaddr(true)?;
    held.bind(([127, 0, 0, 1], 0).into())?;
    let at = held.local_addr()?;
    let node_token = format!("{:032x}", rand::random::<u128>());
    let (node, gw) = configs(dir, http, at, &token, &node_token);
    let node = LocalNode::start(node).await.context("the node")?;
    drop(held);
    let doors = icecore_gateway::open(gw, crate::PRODUCTS)
        .await
        .context("the door")?;
    let http = doors.http.expect("the HTTP door listens");
    Ok(Dev { node, http, token })
}

impl Dev {
    /// The door's URL, as a client on this machine reaches it.
    pub fn url(&self) -> String {
        let mut at = self.http;
        if at.ip().is_unspecified() {
            at.set_ip(std::net::Ipv4Addr::LOCALHOST.into());
        }
        format!("http://{at}")
    }

    /// What `icecore-gateway dev` prints: the variables the quickstart and the `icecore`
    /// command read, and the viewer's link.
    pub fn banner(&self) -> String {
        let url = self.url();
        format!(
            "icecore dev: a node under ./{DIR} and its door at {url}\n\n\
             export ICECORE_URL={url}\n\
             export ICECORE_KEY={key}\n\n\
             The key reaches the streams under {PREFIX}. The viewer: {url}/ui\n",
            key = self.token
        )
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

    fn addr() -> impl Strategy<Value = SocketAddr> {
        let v4 = any::<[u8; 4]>().prop_map(|b| IpAddr::V4(Ipv4Addr::from(b)));
        let v6 = any::<[u8; 16]>().prop_map(|b| IpAddr::V6(Ipv6Addr::from(b)));
        // (the addresses a developer types, as often as any)
        let typed = prop_oneof![
            Just(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            Just(IpAddr::V4(Ipv4Addr::UNSPECIFIED)),
            Just(IpAddr::V6(Ipv6Addr::LOCALHOST)),
            Just(IpAddr::V6(Ipv6Addr::UNSPECIFIED)),
            Just(IpAddr::V4(Ipv4Addr::new(127, 3, 2, 1))),
        ];
        (prop_oneof![typed, v4, v6], any::<u16>()).prop_map(|(ip, port)| (ip, port).into())
    }

    proptest! {
        /// Why: `dev` is run with no config, so what it generates must be what both sides
        /// take: the node as Community takes it (`edition`: one copy, whatever this build's
        /// features, which a workspace build sets to Enterprise's three), and the gateway's
        /// doors as they check a config they open (`doors`). And it serves beyond the machine
        /// only when told to: at any address and with `--listen` or not, the door listens
        /// where it is allowed (loopback, or `--listen`), any page may call it (`*`) only on
        /// loopback, the node listens on loopback alone, and the token reaches `dev/` and
        /// neither other streams nor the usage ledgers.
        #[test]
        fn a_dev_config_passes_both_doors_checks_and_serves_beyond_loopback_only_when_told(
            http in addr(), node_port in 1..u16::MAX, listen: bool,
        ) {
            let loopback = http.ip().is_loopback();
            prop_assert_eq!(allowed(http, listen).is_ok(), loopback || listen);
            let node_at: SocketAddr = ([127, 0, 0, 1], node_port).into();
            let dir = Path::new("/nowhere/.icecore");
            let (node, gw) = configs(dir, http, node_at, "dev_t", "node_t");
            prop_assert!(icecore_node::node::edition(&node, false).is_ok());
            prop_assert_eq!(node.target_copies, 1);
            prop_assert!(node.listen_tcp.is_some_and(|a| a.ip().is_loopback()));
            prop_assert!(node.data_dir.starts_with(dir));
            let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
            let checked = rt.block_on(async { icecore_gateway::doors(&gw, icecore_gateway::DEFAULT_ADMIT, crate::PRODUCTS).map(|_| ()) });
            prop_assert!(checked.is_ok(), "{:?}", checked.err());
            prop_assert_eq!(gw.listen_http, Some(http));
            prop_assert_eq!(gw.listen_tcp, None);
            prop_assert_eq!(gw.cors_origins.clone(), match loopback {
                true => vec!["*".to_string()],
                false => vec![],
            });
            let t = &gw.tokens[0];
            prop_assert_eq!(gw.tokens.len(), 1);
            prop_assert_eq!(t.token.as_str(), "dev_t");
            prop_assert!(t.reads("dev/hello") && t.writes("dev/hello"));
            prop_assert!(!t.reads("acme/hello") && !t.reads("_usage/dev/"));
        }
    }

    /// Why: a restart serves the clients of the run before, so the token is the one it made;
    /// and the token opens the developer's streams, so no other user of the machine reads it.
    #[test]
    fn the_dev_token_is_made_once_kept_and_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path().join(DIR);
        let first = token(&dir).unwrap();
        assert!(first.starts_with("dev_") && first.len() > 30, "{first}");
        assert_eq!(token(&dir).unwrap(), first);
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&dir.join("token")), 0o600);
        assert_eq!(mode(&dir), 0o700);
        let other = tempfile::tempdir().unwrap();
        assert_ne!(token(&other.path().join(DIR)).unwrap(), first);
    }
}

#[cfg(test)]
mod model {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// One request to the door: the status and the body.
    async fn ask(at: SocketAddr, method: &str, path: &str, token: &str, body: &str) -> String {
        let mut s = tokio::net::TcpStream::connect(at).await.unwrap();
        let head = format!(
            "{method} {path} HTTP/1.1\r\nauthorization: Bearer {token}\r\nconnection: close\r\ncontent-length: {}\r\n\r\n{body}",
            body.len()
        );
        s.write_all(head.as_bytes()).await.unwrap();
        let mut got = String::new();
        s.read_to_string(&mut got).await.unwrap();
        got
    }

    /// Why: one command is the whole service on a machine: what it acknowledged is read back
    /// with the token it printed, and again after a restart in the same directory, which
    /// prints the same token. An address beyond the machine is refused before anything is
    /// written.
    #[tokio::test]
    async fn a_dev_run_serves_its_token_and_keeps_its_streams_across_a_restart() {
        let cwd = tempfile::tempdir().unwrap();
        let dir = cwd.path().join(DIR);
        let anywhere: SocketAddr = "0.0.0.0:0".parse().unwrap();
        let refused = start(&dir, anywhere, false).await.err().unwrap();
        assert!(format!("{refused:#}").contains("--listen"), "{refused:#}");
        assert!(!dir.exists());

        let here: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let dev = start(&dir, here, false).await.unwrap();
        assert!(dev.http.ip().is_loopback() && dev.http.port() != 0);
        let banner = dev.banner();
        assert!(banner.contains(&format!("export ICECORE_URL={}", dev.url())));
        assert!(banner.contains(&format!("export ICECORE_KEY={}", dev.token)));
        assert!(banner.contains(&format!("{}/ui", dev.url())));
        let path = "/v1/streams/dev/hello/events";
        let put = ask(dev.http, "POST", path, &dev.token, "hello from dev").await;
        assert!(put.starts_with("HTTP/1.1 200"), "{put}");
        let (token, node) = (dev.token.clone(), dev.node.clone());
        node.shutdown().await;
        drop((dev, node));

        let dev = start(&dir, here, false).await.unwrap();
        assert_eq!(dev.token, token);
        let got = ask(dev.http, "GET", path, &dev.token, "").await;
        assert!(got.contains("hello from dev"), "{got}");
        let other = ask(dev.http, "GET", "/v1/streams/acme/x/events", &dev.token, "").await;
        assert!(other.starts_with("HTTP/1.1 403"), "{other}");
        dev.node.shutdown().await;

        // a wildcard address with --listen is served, and named as this machine reaches it
        let dev = start(&cwd.path().join("other"), anywhere, true)
            .await
            .unwrap();
        assert!(dev.url().starts_with("http://127.0.0.1:"), "{}", dev.url());
        dev.node.shutdown().await;
    }
}
