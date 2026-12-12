//! What the door's tests, and its products' in their own crates, build doors with: a node
//! alone, a door to it serving given products with a tenancy that counts what each tenant
//! used (`admit::testing::Counted`), and requests to it.
#![allow(clippy::unwrap_used)]

use crate::Config;
use crate::admit::{self, testing::Counted};
use crate::frames::Shared;
use crate::http::{Http, Key, Products, Tenant};
use anyhow::Result;
use icecore_node::node::{LocalNode as Node, NodeConfig};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// A node alone, with the default settings but small segments. The default's 1 GiB is
/// zero-filled at open and again by the spare preallocator: 2 GiB of writes per test, and
/// on a disk shared with the other tests' nodes this node's appends and commits wait
/// behind theirs, past an append's deadline (30 s seen in CI).
pub fn one_node(dir: &std::path::Path) -> NodeConfig {
    let mut node = NodeConfig::single(0, "d0", dir.into(), "tok".into());
    node.segment_size = 1 << 20;
    node
}

/// A door to a cluster of one node, changed by `change` before it listens.
pub async fn door(
    products: Products,
    change: impl FnOnce(&mut Http),
) -> (SocketAddr, Arc<Node>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let (_held, at) = icecore_node::test_util::reserve();
    let mut node = one_node(dir.path());
    node.listen_tcp = Some(at);
    let node = Node::open(node).await.unwrap();
    node.spawn_listeners().await.unwrap();
    let (http, at) = door_to(at, products, change).await;
    drop(http);
    (at, node, dir)
}

/// A door to the node at `node`: a gateway of its cluster, and where it listens.
/// The door's `i`th tenant of its config.
pub fn tenant_of(door: &Http, i: usize) -> Arc<Tenant> {
    door.tenants[i].clone()
}

/// The door's `i`th tenant with a key no node takes (these nodes keep no control plane):
/// a revoked key's, from its next question on.
pub fn revoked(door: &Http, i: usize) -> Arc<Tenant> {
    let t = &door.tenants[i];
    Arc::new(Tenant {
        cfg: t.cfg.clone(),
        held: t.held.clone(),
        key: Some(Key::Token("pk_acme_k1_s3cret".into())),
        expires_s: None,
        tails: t.tails.clone(),
    })
}

/// The door's `i`th token from now on the tenant `revoked` says.
pub fn revoke(door: &mut Http, i: usize) {
    door.tenants[i] = revoked(door, i);
}

pub async fn door_to(
    node: SocketAddr,
    products: Products,
    change: impl FnOnce(&mut Http),
) -> (Arc<Http>, SocketAddr) {
    let (http, at, _) = door_counted(node, products, change).await;
    (http, at)
}

/// The door of `cfg`, with a tenancy for tests that counts what each tenant used
/// (`admit::testing::Counted`).
pub fn open_counted(cfg: &Config, products: Products) -> Result<(Arc<Http>, Arc<Counted>)> {
    let counted = Counted::new();
    let admit = counted.clone();
    let shared = Shared::open(cfg, move |_| admit as Arc<dyn admit::Admit>)?;
    Ok((Http::open_with(cfg, shared, products)?, counted))
}

/// As `door_to`, with the door's tenancy, which counts what each tenant used.
pub async fn door_counted(
    node: SocketAddr,
    products: Products,
    change: impl FnOnce(&mut Http),
) -> (Arc<Http>, SocketAddr, Arc<Counted>) {
    let config = format!(
        r#"{{"nodes": ["tcp://{node}"], "node_token": "tok",
                "tokens": [{{"token": "acme", "prefixes": ["acme/"]}},
                           {{"token": "acme-reads", "prefixes": ["acme/"], "write": false}},
                           {{"token": "acme-team", "prefixes": ["acme/team/"]}},
                           {{"token": "bolt", "prefixes": ["bolt/"]}},
                           {{"token": "acme-client", "prefixes": ["acme/echo/tasks/"]}}]}}"#
    );
    let (mut http, counted) =
        open_counted(&serde_json::from_str(&config).unwrap(), products).unwrap();
    change(Arc::get_mut(&mut http).unwrap());
    let at = http.spawn_listener("127.0.0.1:0".parse().unwrap()).await;
    (http, at.unwrap(), counted)
}

/// As `ask`, with more of the head (`name: value\r\n` each).
pub async fn ask_with(
    at: SocketAddr,
    method: &str,
    path: &str,
    token: &str,
    more: &str,
    body: &[u8],
) -> (u16, serde_json::Value) {
    let mut s = TcpStream::connect(at).await.unwrap();
    let head = format!(
        "{method} {path} HTTP/1.1\r\nauthorization: Bearer {token}\r\nconnection: close\r\n{more}content-length: {}\r\n\r\n",
        body.len()
    );
    s.write_all(&[head.as_bytes(), body].concat())
        .await
        .unwrap();
    let mut got = vec![];
    s.read_to_end(&mut got).await.unwrap();
    let got = String::from_utf8(got).unwrap();
    let (head, body) = got.split_once("\r\n\r\n").unwrap();
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    (status, serde_json::from_str(body).unwrap_or_default())
}

pub async fn relay(node: SocketAddr) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let relay = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let via = relay.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let mut conns = tokio::task::JoinSet::new();
        while let Ok((mut from, _)) = relay.accept().await {
            let mut to = TcpStream::connect(node).await.unwrap();
            conns.spawn(async move {
                let _ = tokio::io::copy_bidirectional(&mut from, &mut to).await;
            });
        }
    });
    (via, task)
}
