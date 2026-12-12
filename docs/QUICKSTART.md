# Quickstart

From a key to a session appended, read back and followed as it grows: with `curl`, with the
`icecore` command, in TypeScript and in Python.

Every command and program on this page is run as it is printed here, against three
`icecore-node` processes and the service's gateway, by the scenario "The quickstart's commands
do what it says" (`crates/cluster/tests/acceptance/features/clients.feature`). A block that
follows a stream runs until you interrupt it.

## On your machine

No account, no cluster and no config: one command runs a node and its door, in one process.

```text
docker run --rm -p 127.0.0.1:8080:8080 ghcr.io/aperiodic-io/icecore dev
```

(From a checkout: `cargo run --release -p icecore-gateway-community -- dev`.) It prints what the rest of
this page reads, and the viewer's link:

```text
icecore dev: a node under ./.icecore and its door at http://127.0.0.1:8080

export ICECORE_URL=http://127.0.0.1:8080
export ICECORE_KEY=dev_<32 hex digits>

The key reaches the streams under dev/. The viewer: http://127.0.0.1:8080/ui
```

Paste the two `export` lines into another shell, append the first event of a session, and
read it back:

```sh dev
curl -sSf -X POST "$ICECORE_URL/v1/streams/dev/hello/events" \
  -H "Authorization: Bearer $ICECORE_KEY" \
  --data-binary '{"role":"user","content":"hello from dev"}'
```

```sh dev
curl -sSf "$ICECORE_URL/v1/streams/dev/hello/events" -H "Authorization: Bearer $ICECORE_KEY"
```

And export it for an eval tool, as JSON Lines, a row an event (the body itself where it is
JSON; `?format=calls` makes a row a model call of a session the proxy recorded):

```sh dev
curl -sSf "$ICECORE_URL/v1/streams/dev/hello/export" -H "Authorization: Bearer $ICECORE_KEY"
```

`icecore export dev/ > sessions.jsonl` exports every stream under a prefix; DuckDB makes Parquet
of it: `duckdb -c "COPY (FROM read_json('sessions.jsonl')) TO 'sessions.parquet'"`.

Follow it from TypeScript, with the SDK as `node_modules/icecore` ([below](#typescript)):

```js dev
import { Icecore } from 'icecore';

const icecore = new Icecore({ url: process.env.ICECORE_URL, key: process.env.ICECORE_KEY });
const text = (event) => new TextDecoder().decode(event.body);

await icecore.append('dev/hello', JSON.stringify({ role: 'assistant', content: 'hello from TypeScript' }));

// the session from its start, then each new event as it is stored
for await (const page of icecore.tail('dev/hello')) {
  for (const event of page.events) console.log('tail', text(event));
  break; // (without this it follows the session until the program ends)
}
```

The rest of this page works against it with `dev/` in place of `acme/`. The streams and the
key are kept under `./.icecore` (in the container, `/data/.icecore`: `-v icecore:/data` keeps
them for the next container), and a restart serves the same key. It is one Community node
with one copy: an append is answered once the event is on its disk. The door listens on a
loopback address alone; `--http 0.0.0.0:8080 --listen` serves beyond the machine (the image
does so inside its container, which is why the `docker run` above publishes the port on
`127.0.0.1` alone). These blocks are run as printed by the scenario "icecore-gateway dev
serves the quickstart and keeps what it acknowledged across a kill"
(`crates/cluster/tests/acceptance/features/dev.feature`).

## What you hold

The service's URL, and a key: `pk_<tenant>_<key>_<secret>`. The key opens the streams whose
names start with your tenant's id and a slash, and nothing else. On this page the tenant is
`acme`, so its streams are `acme/...`; a stream exists once something is appended to it.
Names under `acme/agents/` are agents' mailboxes and replies, kept raw by the service (as the
Rust SDK writes them, `clients/typescript/README.md`): don't put sessions there.
Every block here reads the two from the environment:

```text
ICECORE_URL=https://<the service>
ICECORE_KEY=pk_acme_<key>_<secret>
```

A session is one stream. Each request of the session is appended whole, as one event; the
service stores what the request adds to the ones before it, and gives every event back
whole. An append is answered once the event is on two nodes' disks.

## curl

Append an event (the body is the event, whatever its bytes), and get where it is stored:

```sh
curl -sSf -X POST "$ICECORE_URL/v1/streams/acme/hello/events" \
  -H "Authorization: Bearer $ICECORE_KEY" \
  --data-binary '{"role":"user","content":"hello from curl"}'
```

```json
{"epoch":1795419701882271098,"seq":0,"writer":"http-18ea9aaedd69fbe5"}
```

Read the session from its start. The answer's `cursor` is the position after its events:
give it back as `?cursor=` to read on, and an answer with no events is the end, for now.

```sh
curl -sSf "$ICECORE_URL/v1/streams/acme/hello/events" -H "Authorization: Bearer $ICECORE_KEY"
```

```json
{"cursor":"eyJ...","events":[{"epoch":1795419701882271098,"seq":0,"text":"{\"role\":\"user\",\"content\":\"hello from curl\"}","time_us":1795419701882000,"writer":"http-18ea9aaedd69fbe5"}]}
```

An event's body is `text` when it is UTF-8, else `base64`.

Follow it: the same pages as server-sent events, then each new event as it is stored. A
message's `id` is its page's cursor, so `?cursor=` (or a `Last-Event-ID` header) goes on
after a connection that dropped.

```sh tail
curl -sSf -N "$ICECORE_URL/v1/streams/acme/hello/tail" -H "Authorization: Bearer $ICECORE_KEY"
```

## The `icecore` command

`cargo build -p icecore-cli` builds it (`target/debug/icecore`: put `target/debug` on your `PATH`,
or call it by that path). It reads `ICECORE_URL` and
`ICECORE_KEY` (and `ICECORE_CA`, a PEM file, if the service's certificate is under a CA of
your own), and prints the service's JSON.

```sh
echo '{"role":"user","content":"hello from the CLI"}' | icecore append acme/hello
icecore read acme/hello
icecore ls
icecore usage
```

`read` prints a page a line, to the end of the stream; `--cursor` takes a page's `cursor`.
`icecore export acme/hello` prints the session as rows for an eval tool, JSON Lines to where
the stream ended when it began (`--format calls`, `--from-ms`, `--to-ms`; a name ending in `/` exports each stream
under it).
`icecore usage` is the Enterprise gateway's: against `icecore dev` it answers `404`.
`icecore rm acme/hello` deletes the stream. `tail` prints the pages and then each new one, and
connects again by itself from the last page it printed:

```sh tail
icecore tail acme/hello
```

## TypeScript

`clients/typescript` in this repository: one file over `fetch`, no dependencies (Node 20.16
or later, Deno 2.1+, Bun 1.2.6+; not a browser's page, where the key would be anyone's). An `epoch` is
nanoseconds since 1970, past what a `number` holds exactly: the SDK gives it as a `bigint`.
It is not on npm yet: use it from a checkout, as `node_modules/icecore`.

```js
import { Icecore } from 'icecore';

const icecore = new Icecore({ url: process.env.ICECORE_URL, key: process.env.ICECORE_KEY });
const text = (event) => new TextDecoder().decode(event.body);

const at = await icecore.append('acme/hello', JSON.stringify({ role: 'user', content: 'hello from TypeScript' }));
console.log('stored as', at.writer, String(at.epoch), at.seq);

// the session so far, a page at a time
let page = await icecore.read('acme/hello');
while (page.events.length > 0) {
  for (const event of page.events) console.log('read', text(event));
  page = await icecore.read('acme/hello', { cursor: page.cursor });
}

// the session from its start, then each new event as it is stored
for await (const next of icecore.tail('acme/hello')) {
  for (const event of next.events) console.log('tail', text(event));
  break; // (without this it follows the session until the program ends)
}
```

## Python

`clients/python/icecore.py` in this repository: one module over the standard library (Python
3.10 or later), and the codec its `writer` encodes with, a shared library. It is not on PyPI
yet. Install a wheel, which carries the codec built for its platform (Linux x86-64 and
aarch64, macOS arm64 and x86-64, Windows x86-64): CI's `wheels` job uploads one a platform, or
`pip install clients/python` builds one for yours (it needs cargo). Without a wheel, put
`clients/python` on `PYTHONPATH` once `clients/codec/build.sh` has put the library there, or
name the library in `ICECORE_CODEC`.

```python
import json
import os

from icecore import Icecore

icecore = Icecore(os.environ["ICECORE_URL"], os.environ["ICECORE_KEY"])

at = icecore.append("acme/hello", json.dumps({"role": "user", "content": "hello from Python"}))
print("stored as", at["writer"], at["epoch"], at["seq"])

# the session so far, a page at a time
page = icecore.read("acme/hello")
while page.events:
    for event in page.events:
        print("read", event.body.decode())
    page = icecore.read("acme/hello", page.cursor)

# the session from its start, then each new event as it is stored
for page in icecore.tail("acme/hello"):
    for event in page.events:
        print("tail", event.body.decode())
    break  # (without this it follows the session until the program ends)
```

## Owning a stream

An agent that owns its session's stream gives its events dense sequence numbers (0, 1, 2 and
on), and an agent that claims the stream later (the session resumed elsewhere) fences it: the
first one's next append is refused. Through the service's gateway, which holds the owner for
the claim (the design notes):

```js owned
import { Icecore } from 'icecore';

const icecore = new Icecore({ url: process.env.ICECORE_URL, key: process.env.ICECORE_KEY });
const owner = await icecore.claim('acme/session-ts'); // every event below owner.nextSeq is acknowledged
const at = await owner.append(JSON.stringify({ role: 'user', content: 'hello' })); // { epoch, seq, next_seq }
await owner.append('{"role":"assistant"}', { expectSeq: owner.nextSeq }); // only at that number
console.log('claimed at', String(owner.epoch), 'first event', at.seq, 'next', owner.nextSeq);
// another process that kept the claim's epoch: icecore.owner('acme/session-ts', owner.epoch)
```

```python owned
import json
import os

from icecore import Icecore

icecore = Icecore(os.environ["ICECORE_URL"], os.environ["ICECORE_KEY"])
owner = icecore.claim("acme/session-py")  # every event below owner.next_seq is acknowledged
at = owner.append(json.dumps({"role": "user", "content": "hello"}))  # epoch, seq, next_seq
owner.append('{"role": "assistant"}', expect_seq=owner.next_seq)  # only at that number
print("claimed at", owner.epoch, "first event", at["seq"], "next", owner.next_seq)
# another process that kept the claim's epoch: icecore.owner("acme/session-py", owner.epoch)
```

`claim(stream, encode=True)` (TypeScript: `{ encode: true }`) sends each event encoded: the
gateway decodes it, and an owned stream stores its events as they were appended, so encoding
saves bytes on the wire, not in storage. An owner's append is sent again only after 429. Its refusals:

| Status, code | TypeScript and Python | What to do |
|---|---|---|
| 409 `fenced` | `Fenced` (`epoch`: the newer claim's) | Another claim took the stream: stop, or claim again knowing it fences that one |
| 409 `reclaim` | `Reclaim` | The gateway holds no owner of your claim (it restarted): nothing was stored; claim again |
| 409 `seq_mismatch` | `SeqMismatch` (`nextSeq` / `next_seq`) | The stream is not where you expected: nothing was stored |
| 404 `deleted` | `Deleted` (`deletedBelow` / `deleted_below`) | The stream was deleted |

The SDKs never claim again by themselves: a claim fences whoever claimed since, so whether to
is yours to decide. Send each stream's requests to one gateway (the service routes by stream):
a `Reclaim` then follows only a gateway's restart.

### Fork a session

A fork copies an owned stream's first `at` events into a new owned stream of the same tenant,
then writes a fork event `{"at":N,"from":"<stream>","type":"fork"}` at `at`; the fork's own
events go on at `at + 1`. It returns the fork's owner, or `null` / `None` if the stream is
already this fork (claim it to write): that can be your own fork, retried after its answer
was lost. A fork cut short (a timeout, a gateway restarted) goes on
from where it got to when asked again.

```js fork
import { Icecore } from 'icecore';

const icecore = new Icecore({ url: process.env.ICECORE_URL, key: process.env.ICECORE_KEY });
// the session above after its first 2 events: they, the fork event at 2, then its own
const fork = await icecore.fork({ from: 'acme/session-ts', at: 2, to: 'acme/session-ts-alt' });
await fork?.append('{"role":"user","content":"a different turn"}'); // at sequence number 3
console.log('forked, next', fork?.nextSeq);
```

```python fork
import os

from icecore import Icecore

icecore = Icecore(os.environ["ICECORE_URL"], os.environ["ICECORE_KEY"])
fork = icecore.fork("acme/session-py", 2, "acme/session-py-alt")
print("forked, next", fork.next_seq if fork else None)
```

```sh fork
icecore fork acme/session-ts --at 1 acme/session-ts-cli   # {"epoch":...,"next_seq":2}
```

Go (`Client.Fork(ctx, from, at, to)`) forks over the nodes' own protocol, with a node token.
Refused: 403 `Forbidden` (another tenant's stream); 409 `ForkRefused`, whose `code` says why:
`not_owned` (not an owned stream), `beyond_end` (past its end: `len` events), `conflict` (the
target is a fork of it at another point), `exists` (the target is some other stream).

## An agent's tool calls, each recorded once

An agent's journal claims its session's stream and records each tool call's result in it.
Run again (a restart, or a second replica of the agent), it returns a recorded result instead
of calling the tool, and a replica that a newer one superseded (a zombie) is refused at its
next step: its result is never recorded, and the live replica makes the call itself.

```js journal
import { Icecore } from 'icecore';

const icecore = new Icecore({ url: process.env.ICECORE_URL, key: process.env.ICECORE_KEY });
const journal = await icecore.journal('acme/agent-ts');
const weather = await journal.step('weather', async () => ({ city: 'Lisbon', sky: 'clear' })); // runs once
const again = await (await icecore.journal('acme/agent-ts')).step('weather', async () => ({ sky: 'never asked' }));
console.log('recorded', JSON.stringify(weather), 'replayed', JSON.stringify(again));
```

```python journal
import os

from icecore import Icecore

icecore = Icecore(os.environ["ICECORE_URL"], os.environ["ICECORE_KEY"])
journal = icecore.journal("acme/agent-py")
weather = journal.step("weather", lambda: {"city": "Lisbon", "sky": "clear"})  # runs once
again = icecore.journal("acme/agent-py").step("weather", lambda: {"sky": "never asked"})
print("recorded", weather, "replayed", again)
```

A step is recorded once; its tool runs again only where a run's result was never recorded (a
zombie's, or one whose answer was lost). Make a tool that acts on the world idempotent, or
have it check before it acts. A `Fenced` journal stops; after `Reclaim` (the gateway
restarted) or a failure whose outcome is not known, take a new journal: it reads what was
recorded.

## An OpenAI Agents SDK session

`IcecoreSession` (Python, `icecore_agents`) keeps an [OpenAI Agents
SDK](https://openai.github.io/openai-agents-python/sessions/) agent's conversation in a stream,
one a session id: pass it to `Runner.run(agent, input, session=session)`. A session that only
reads (a transcript view, a request that shows the history) fences no one. It claims the
stream at its first add or pop, so a process that adds to the session later (the agent
resumed elsewhere) supersedes the one before: that one's next turn is refused (`Fenced`), and
nothing of it is stored. A turn that read the history before another process added to it is
refused its claim (`SeqMismatch`), and that session stays refused: take a new one, and run the
turn again. Two processes never interleave silently.

```python agents
import asyncio
import os

from icecore import Icecore
from icecore_agents import IcecoreSession

icecore = Icecore(os.environ["ICECORE_URL"], os.environ["ICECORE_KEY"])


async def main():
    session = IcecoreSession("acme/chat-py", icecore)  # Runner.run(agent, "hello", session=session)
    await session.add_items([{"role": "user", "content": "hello"}, {"role": "assistant", "content": "hi"}])
    print("popped", await session.pop_item())
    print("history", await IcecoreSession("acme/chat-py", icecore).get_items())  # another process


asyncio.run(main())
```

The stream holds `{"items": [...]}` for each `add_items`, and a marker for each `pop_item`
(`{"pop": true}`) and `clear_session` (`{"clear": true}`): the history is what they add up
to. Each entry carries an id and goes at the end the session read (`Icecore-Expect-Seq`): an
add whose answer was lost (a connection cut, a timeout, a 503) reads the stream again and
looks for its entry, sending it again with the same id at the same end until it finds it, so
the call succeeds and the items are stored once. `session_settings` (the
SDK's `SessionSettings`) gives `get_items` its default `limit`. After `Fenced`, or `Reclaim`
(the gateway restarted), take a new session: it reads the history. A cleared history stays in
the stream, and a new session reads it again from the start.

## What the SDKs do for you

- **A tail goes on.** When its connection drops, or says nothing for 45 seconds (the service
  says "nothing new" every 15), it connects again from the position after the last page it
  gave you: no event is lost and none comes twice. Keep `page.cursor` if your program must
  go on after a restart of its own.
- **An append is stored at least once.** The service gives an append over HTTP no identity,
  so the SDKs send one again only when the service refused it before storing it (429, over
  your rate). An append that fails any other way (503, a connection lost) may be stored:
  whether to send it again is yours to decide, and a second copy is a second event.
- **A refusal is an error of its own type**, with the service's words as its message:

  | Status | TypeScript and Python | What to do |
  |---|---|---|
  | 401 | `Unauthorized` | The key is unknown or revoked: get another |
  | 403 | `Forbidden` | The stream is not under your tenant's id |
  | 429 | `RateLimited` | Over your append rate, still after the retries: slow down |
  | 507 | `QuotaExceeded` | At your quota of stored bytes: delete streams |
  | others | `IcecoreError` (`status`) | 503: the cluster did not answer in time |

  The `icecore` command ends with status 1 and one line that starts with the status
  (`icecore: 401 Unauthorized: ...`).

The requests themselves, their limits and what the service holds for them are in
[`ARCHITECTURE.md`](ARCHITECTURE.md), "The HTTP door".

Agent mailboxes, request/reply, sessions and checkpoints are conventions of the Rust SDK over
the nodes' own protocol: [`clients/rust/README.md`](../clients/rust/README.md), "Agents".
