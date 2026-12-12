#![forbid(unsafe_code)]
//! The Community gateway: the doors with the operator's tokens and no tenancy
//! (`admit::Operator`; the Enterprise gateway is icecore-tenancy's `icecore-gateway`).

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let operator: icecore_gateway::MakeAdmit =
        |_| std::sync::Arc::new(icecore_gateway::admit::Operator);
    icecore_gateway_community::serve::main("icecore-gateway-community", operator).await
}
