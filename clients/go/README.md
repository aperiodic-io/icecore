# Icecore Go client

The Go client for [Icecore](https://github.com/aperiodic-io/icecore): it speaks the nodes' native
protocol, to every node of one cluster. It is published from that repository's `clients/go`, which
takes no pull requests: please open issues there.

```sh
go get github.com/aperiodic-io/icecore/clients/go
```

(Go 1.25 or later: the module's `go.mod` says so.)

A release of the module is a tag of that repository named for its directory:
`clients/go/vX.Y.Z` (`go get github.com/aperiodic-io/icecore/clients/go@vX.Y.Z`).

## Usage

```go
import icecore "github.com/aperiodic-io/icecore/clients/go"

cl, err := icecore.Connect([]string{"tcp://node-0:7000", "tcp://node-1:7000"}, "my-token")
defer cl.Close()

// Write
p := cl.Producer("orders", "checkout-service")
p.Send(timeUs, []byte("order-1001"), payload) // (time, dedup id, payload)
err = p.Sync(ctx) // waits until every event sent so far is durable

// Read, resuming from the group's last commit
c, err := cl.Consumer(ctx, "orders", "billing", icecore.Committed(icecore.Beginning()))
events, err := c.Poll(ctx, 1<<20)
err = c.Commit(ctx)
```

Compacted streams work the same way: `p.Put(timeUs, key, value)` to write and
`cl.Latest(ctx, stream)` to read the newest value of every key. `cl.Follow` is a live feed of
any number of streams: each stream is fed from its preferred node, so subscribers spread over
the nodes, and their feeds are merged (in order per stream, in no order across streams).

### Which read

| You want | Use | It |
|---|---|---|
| Live events of many streams, as they are stored | `cl.Follow(ctx, streams)`, then `Next` | waits on the node (pushed); has no position: one opened again starts from now. It has a part on each of its streams' preferred nodes and ends when any of them goes, so a node's restart ends every `Follow`: for nothing missed across one, use `Tail` |
| Every event of one stream once, from a position, as it is stored | `cl.Tail(ctx, stream, cursor)`, then `Next` | waits on the node (pushed); keeps its position (`Cursor`): one opened again from it, on any node, gives the rest |
| Every event once, at your own pace, with a group's commits and a dedup window | `cl.Consumer`, then `Poll` | answers at once, with nothing when caught up: poll again, or wait on a `Tail` |

`Close` ends the client: requests in flight fail, an append still being retried ends with its
outcome unknown, and a request after it fails with `ErrClosed`. A `Follow` and a `Tail` have
connections of their own: close each with its own `Close`.

## Batching without linger

While any of a producer's appends is unanswered (`CoalesceAt`), a `Flush` does not send its
events as a batch of their own: they join one batch held, up to the batch limits (4,096 events,
1 MiB), which goes as soon as none is unanswered. A burst of `Send` then `Flush` with no linger
goes as a few large batches, not one per message; a `Flush` with none unanswered goes at once. A batch, once
sent, never changes: a retry carries its very bytes. Each `Flush` keeps its own outcome, told oldest
first as below: those that joined a batch are told after its first, acked with it or refused with
it. `InFlight` and `Reap` count them as before; `MaxInFlight` counts the batches.

## When an append fails

A producer keeps up to 128 batches (8 MiB) in flight and tells you their outcomes oldest first,
through `Flush`, `Sync`, `Reap` and `Reaped`. A batch's ack is told only once every batch before it has settled: one that has
not holds the acks of those after it (head-of-line, as Kafka's acks are). A failed batch is one of
three:

- **Refused** (`ErrRefused`): nothing of it is stored, for example because its key was revoked. The
  producer goes on in a new epoch of its writer. The batches you sent after it in the old epoch
  are told refused too, even ones a node stored: they lie past its gap, and no reader reads them.
  Send their events again if you still may, under the same dedup ids or new ones: a copy stored
  past the gap is never read, and its ids leave the nodes' dedup windows once the writer's new
  epoch arrives.
- **Outcome unknown, not sent again** (`ErrOutcomeUnknown`): refused after an attempt whose outcome was not
  known, which may have stored it; or sent after such a batch in its epoch. The producer does not
  send it again, and goes on in a new epoch. Its events may be read once already, or never (past a
  gap): sending them again may store them twice. Which matters more is yours to decide.
- **Still in flight** (`ErrStillInFlight`): the oldest batch's outcome is unknown at its append deadline (no
  node settled it: every node down, or full). The producer sends it again in its place; call
  `Sync` again to wait for it.

Every attempt carries the batch's very bytes, so a retry is stored once. Each round of attempts
over the nodes waits longer than the one before (25 ms, doubled to 1 s, with jitter), so a node
that answers "not now" is not flooded.

## TLS

A node that serves TLS is `tls://host:port`. Its certificate is checked against the system's CAs
and the address's host, or against the CAs of `cl.TLS`, set before the first request:

```go
ca, _ := os.ReadFile("ca.pem")
roots := x509.NewCertPool()
roots.AppendCertsFromPEM(ca)

cl, err := icecore.Connect([]string{"tls://node-0:7000", "tls://node-1:7000"}, "my-token")
cl.TLS = &tls.Config{RootCAs: roots}
```

Clients are known by their token, not by a certificate.

## Timeouts

Set before the first request:

| Field | Default | What |
|---|---|---|
| `RPCTimeout` | 1.5 s | how long a request waits for its node's answer |
| `AppendDeadline` | 30 s | how long an append is tried on the nodes in turn before its outcome is unknown: the oldest batch is then sent again in its place (`ErrStillInFlight`) |
| `AppendWindow` | 8 | how many frames of appends a node may have unanswered |

A `ctx` bounds how long a call waits, not an append in flight: that one is tried until it
settles or `Close`.

## Tests

```sh
ICECORE_NODE=/path/to/icecore-node go test -race ./...
```

The integration tests start real `icecore-node` processes from `$ICECORE_NODE` (in icecore:
`cargo build --release -p icecore-cluster --bin icecore-node`), and are skipped without it.
