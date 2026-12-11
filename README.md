# Icecore

**The audit trail for AI agents.** Icecore records every session of every agent as it happens:
each model call, tool call and result, in order, kept whole for years. Follow a session live,
replay it from any point, prove it has not changed since it was written, and export it to your
eval tools.

This repository is Icecore's open core, under Apache-2.0: the server (one node or a replicated
cluster), its storage, the wire protocol, the HTTP gateway and the SDKs.
[Hosted Icecore](https://icecore.eu) runs it for you in the EU, or in your own cloud account.

[Website](https://icecore.eu) · [Quickstart](docs/QUICKSTART.md) ·
[Architecture](docs/ARCHITECTURE.md) · [Verification](spec/README.md)

## Why Icecore

- **Nothing acknowledged is lost.** An append is fsynced on its copies, in different failure
  domains, before it is acknowledged. There is no leader to fail over, and a retried append is
  stored once.
- **Every session, in order.** A session is one stream. A reader's cursor is valid on every
  node, so a reader that moves to another node carries on where it was.
- **Provably unchanged.** A session's digest is a SHA-256 chain over its events, which anyone can
  recompute from an export.
- **Stored once.** The context an agent sends again on every call is stored once: the session
  codec compresses each event against the one before it.
- **Speaks your agent's protocols.** OpenTelemetry (OTLP/HTTP traces and logs, with the GenAI
  semantic conventions), a recording model proxy, MCP, A2A, AG-UI and a plain HTTP API, plus SDKs
  for Rust, Go, Python and TypeScript.
- **Verified.** The protocol is model-checked, the storage engine proved with Kani and
  property tests, the decoders fuzzed and the cluster tested with Jepsen. What is checked, and
  how, is in [spec/README.md](spec/README.md).

## Quickstart

One command runs a node and its gateway, with no account and no config:

```sh
docker run --rm -p 127.0.0.1:8080:8080 ghcr.io/aperiodic-io/icecore dev
```

It prints a key for the streams under `dev/` and a link to the viewer. Paste its two `export`
lines into another shell, then append an event and read it back:

```sh
curl -sSf -X POST "$ICECORE_URL/v1/streams/dev/hello/events" \
  -H "Authorization: Bearer $ICECORE_KEY" \
  --data-binary '{"role":"user","content":"hello"}'

curl -sSf "$ICECORE_URL/v1/streams/dev/hello/events" -H "Authorization: Bearer $ICECORE_KEY"
```

### Record an agent with OpenTelemetry

An agent already instrumented with OpenTelemetry needs no code change. Point its exporter at
Icecore:

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT="$ICECORE_URL"
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer%20$ICECORE_KEY"
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
```

Spans and logs that carry `gen_ai.conversation.id` (or `session.id`) are stored as one stream
per conversation, `dev/<conversation id>`; the rest as one stream per trace.

[docs/QUICKSTART.md](docs/QUICKSTART.md) goes on to following a session live, exports, the
`icecore` command and the SDKs. Its commands run in CI exactly as printed.

## Build from source

Icecore builds on Linux with the toolchain pinned in `rust-toolchain.toml`:

```sh
cargo build --release -p icecore-node --bin icecore-node-community
cargo test --workspace
```

## Repository layout

| Path | What |
|---|---|
| `crates/storage` | The segment log: group commit, indexes, recovery, retention |
| `crates/node` | The node: streams, dedup, packs, and the one-node binary (`icecore-node-community`) |
| `crates/cluster` | The clustered node (`icecore-node`): replication, repair, placement, moves and the control plane. For a cluster, run this binary |
| `crates/wire` | The wire protocol, framing and transport |
| `crates/gateway` | The HTTP gateway: the REST API, OpenTelemetry ingest, the model proxy, MCP, A2A, AG-UI and the viewer |
| `clients/codec` | The session codec: each event a zstd frame with its writer's previous event as its prefix |
| `clients/` | The Rust, Go, Python and TypeScript SDKs |
| `fuzz/` | Fuzz targets of the decoders |

## Editions

The open core is the whole storage engine and cluster. Multi-tenancy (tenants, keys, quotas and
usage) is in the Enterprise edition, which runs [hosted Icecore](https://icecore.eu) and
deployments in your own cloud account.

## Used by

- [Aperiodic](https://aperiodic.io)
- Unsquared

## Contributing

This repository is exported from Icecore's main repository, so it takes no pull requests.
Bug reports and questions are welcome as [issues](https://github.com/aperiodic-io/icecore/issues).

## License

[Apache-2.0](LICENSE). Copyright 2026 Aperiodic Limited.
