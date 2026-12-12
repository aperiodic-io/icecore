//! The agents' protocols at the gateway: MCP (`/mcp`, `mcp`), its tasks extension kept in owned
//! streams (`tasks`), and A2A (`/a2a/<agent>`, `a2a`), each an `http::Adapter` of the door, the
//! two JSON-RPC 2.0 doors sharing one envelope (`mcp::envelope`).
#![forbid(unsafe_code)]

pub mod a2a;
pub mod mcp;
pub mod tasks;

use icecore_gateway::http::Http;
use std::sync::Arc;

/// The door, as these products' code takes it: `Http`'s calls (by `Deref`), and their own
/// (`impl AgentDoor` in each module).
#[derive(Clone)]
pub(crate) struct AgentDoor(pub(crate) Arc<Http>);

impl std::ops::Deref for AgentDoor {
    type Target = Http;
    fn deref(&self) -> &Http {
        &self.0
    }
}

/// The door's products in these crates' tests: MCP and A2A, as the gateway asks them.
#[cfg(test)]
pub(crate) const PRODUCTS: icecore_gateway::http::Products = |cfg| {
    Ok(vec![
        Arc::new(mcp::Mcp::new(cfg)),
        Arc::new(a2a::A2a::new(cfg)?),
    ])
};

/// `testkit::door`, serving `PRODUCTS`.
#[cfg(test)]
pub(crate) async fn door(
    change: impl FnOnce(&mut Http),
) -> (
    std::net::SocketAddr,
    Arc<icecore_node::node::LocalNode>,
    tempfile::TempDir,
) {
    icecore_gateway::testkit::door(PRODUCTS, change).await
}

/// `testkit::door_to`, serving `PRODUCTS`.
#[cfg(test)]
pub(crate) async fn door_to(
    node: std::net::SocketAddr,
    change: impl FnOnce(&mut Http),
) -> (Arc<Http>, std::net::SocketAddr) {
    icecore_gateway::testkit::door_to(node, PRODUCTS, change).await
}

/// A name the door takes (`http::named`), of 1 to 40 characters: any but control ones, no
/// `..` segment, none of the nodes' own (as the door's own props test draws them).
#[cfg(test)]
pub(crate) fn stream_name() -> impl proptest::strategy::Strategy<Value = String> {
    use proptest::strategy::Strategy;
    "[^\\x00-\\x1f\\x7f]{1,40}".prop_map(|n| {
        let n = (n.split('/'))
            .map(|s| if s == ".." { "._." } else { s })
            .collect::<Vec<_>>()
            .join("/");
        if n.starts_with('_') {
            format!("a{n}")
        } else {
            n
        }
    })
}
