//! The Community gateway's process (`icecore-gateway-community`, and the Enterprise
//! `icecore-gateway` of icecore-tenancy): icecore-gateway's doors with the products they serve
//! (`PRODUCTS`), its arguments (`serve`), and `dev`, a node and its door in one process.
#![forbid(unsafe_code)]

pub mod dev;
pub mod serve;

/// The products a gateway serves above the door's routes, in the order the door asks them
/// (`icecore_gateway::http::Adapter`): Durable Streams, the LLM proxy, MCP, A2A, OTLP.
pub const PRODUCTS: icecore_gateway::http::Products = |cfg| {
    let mut all: Vec<std::sync::Arc<dyn icecore_gateway::http::Adapter>> = vec![
        std::sync::Arc::new(icecore_durable::Durable::default()),
        std::sync::Arc::new(icecore_proxy::Proxy::new(cfg)?),
    ];
    all.push(std::sync::Arc::new(icecore_agents::mcp::Mcp::new(cfg)));
    all.push(std::sync::Arc::new(icecore_agents::a2a::A2a::new(cfg)?));
    all.push(std::sync::Arc::new(icecore_otlp::Otlp::default()));
    Ok(all)
};

#[cfg(test)]
mod model {
    use icecore_gateway::admit::Use;
    use icecore_gateway::testkit::{ask_with, door_counted, door_to};

    /// Why: a tenant is billed a request for each one it makes, whichever product it reaches
    /// (the streams, Durable Streams, MCP, A2A, the LLM proxy), and one alone: metered where
    /// the request's tenant is found. A request no tenant makes is metered to none.
    #[tokio::test]
    async fn each_request_is_metered_once_to_its_tenant_whatever_it_reaches() {
        let (_door, at, counted) =
            door_counted("127.0.0.1:1".parse().unwrap(), crate::PRODUCTS, |_| {}).await;
        let requests = || counted.used("acme/", Use::Requests);
        let mcp = br#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
        let asks: [(&str, &str, &str, &[u8]); 5] = [
            ("GET", "/v1/streams/acme%2Fs/events", "", b""),
            ("GET", "/v1/stream/acme/d", "", b""),
            ("POST", "/mcp", "content-type: application/json\r\n", mcp),
            ("POST", "/a2a/acme/agent", "", b"{}"),
            (
                "POST",
                "/v1/proxy/none/v1/messages",
                "icecore-key: acme\r\n",
                b"{}",
            ),
        ];
        for (method, path, more, body) in asks {
            let before = requests();
            ask_with(at, method, path, "acme", more, body).await;
            assert_eq!(requests(), before + 1, "{method} {path}");
        }
        let before = requests();
        ask_with(at, "GET", "/v1/stream/acme/d", "nobody", "", b"").await;
        assert_eq!(requests(), before, "no tenant's");
    }

    /// Why: the door asks its products in one order (`crate::PRODUCTS`, `Http::serve`), and each
    /// keeps the checks it makes before a token's: `/health`, `/ui` and a preflight need none;
    /// MCP refuses a foreign `Origin` (a page's, DNS rebinding) and a method other than POST
    /// before it looks at one; the proxy's token is `Icecore-Key`; a path no product takes is the
    /// door's own, and one the door has no route for is 404 whoever asks.
    #[tokio::test]
    async fn the_door_asks_its_products_in_order_each_with_its_own_checks_first() {
        let (_door, at) = door_to("127.0.0.1:1".parse().unwrap(), crate::PRODUCTS, |_| {}).await;
        let mcp = r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
        let asks = [
            ("GET", "/health", "", "", 200, ""),
            ("GET", "/ui", "", "", 200, ""),
            (
                "POST",
                "/mcp",
                "origin: https://evil.example\r\n",
                mcp,
                403,
                "origin",
            ),
            ("GET", "/mcp", "", "", 405, "POST only"),
            ("POST", "/mcp", "", mcp, 401, "token"),
            ("GET", "/v1/stream/acme/d", "", "", 401, "token"),
            (
                "POST",
                "/v1/proxy/none/v1/messages",
                "",
                "{}",
                401,
                "Icecore-Key",
            ),
            ("POST", "/a2a/acme/agent", "", "{}", 401, "token"),
            ("POST", "/v1/traces", "", "", 401, "token"),
            ("GET", "/v1/traces", "", "", 404, "no such request"),
        ];
        for (method, path, more, body, status, why) in asks {
            let (got, r) = ask_with(at, method, path, "nobody", more, body.as_bytes()).await;
            assert_eq!(got, status, "{method} {path}: {r}");
            let said = r["error"].as_str().unwrap_or_default();
            assert!(said.contains(why), "{method} {path}: {r}");
        }
        // a path of the door's own, past every product: its token asked for
        let (got, _) = ask_with(at, "GET", "/v1/streams/acme%2Fs/events", "nobody", "", b"").await;
        assert_eq!(got, 401);
    }
}
