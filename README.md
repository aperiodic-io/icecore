# Icecore

Icecore is a durable log for agent sessions: a session is recorded as it happens, tailed live,
replayed from any point, and stored once, compactly. It runs on an event broker with no leader to
fail over: every append is fsynced before it is acknowledged, retries are deduplicated, and a
reader's cursor is valid on every node.

This repository is Icecore's open core (Apache-2.0): the single-node Community server, its storage,
the wire protocol, the HTTP gateway and the SDKs.

| Path | What |
|---|---|
| `crates/storage` | The segment log: group commit, indexes, recovery, retention |
| `crates/node` | The node: streams, dedup, packs, and the Community binary (`icecore-node-community`) |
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
