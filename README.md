# Icecore

Icecore is a durable log for agent sessions: a session is recorded as it happens, tailed live,
replayed from any point, and stored once, compactly. It runs on an event broker with no leader to
fail over: every append is fsynced before it is acknowledged, retries are deduplicated, and a
reader's cursor is valid on every node.

This repository is Icecore's open core (Apache-2.0): the node and clusters of it (replication, repair,
placement, hand-off and the control plane for the list of nodes), its storage, the wire protocol, the
HTTP gateway and the SDKs. Multi-tenancy (tenants, keys, quotas, usage) is the Enterprise edition's.

| Path | What |
|---|---|
| `crates/storage` | The segment log: group commit, indexes, recovery, retention |
| `crates/node` | The node: streams, dedup, packs, and the one-node binary (`icecore-node-community`) |
| `crates/cluster` | The clustered node (`icecore-node`): replication, repair, placement, moves and the control plane. For a cluster run this binary |
| `crates/wire` | The wire protocol, framing and transport |
| `clients/codec` | The session codec: each event a zstd frame with its writer's previous event as its prefix |
| `crates/gateway` | The HTTP gateway, for clients with no SDK |
| `clients/` | The Rust, Go, Python and TypeScript SDKs |
| `fuzz/` | Fuzz targets of the decoders |

Start with [docs/QUICKSTART.md](docs/QUICKSTART.md). The design and its guarantees are in
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), what is verified and how in
[spec/README.md](spec/README.md).

```sh
cargo build --release -p icecore-node --bin icecore-node-community
cargo test --workspace
```

This repository is exported from Icecore's main repository, so it takes no pull requests: please
open an issue.
