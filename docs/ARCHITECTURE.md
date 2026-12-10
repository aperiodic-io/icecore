# Icecore mesh POC: architecture and guarantees

## The idea in one paragraph

Apache Iggy 0.10 replicates every partition with Viewstamped Replication
(VSR). Each partition has one primary, and every produce for that partition goes
through it. The primary assigns offsets, sends `prepare` to its backups,
waits for a quorum and then commits. The mesh removes consensus from the data
path. The unit of replication is a **writer log** `(stream, writer, epoch)` with
exactly one writer. The writer numbers its own events, so there is nothing to
agree on. Any node accepts an append for any log. It writes the batch to its own
WAL and, in parallel, sends the same bytes to one peer per other failure domain.
It acknowledges once `copies` distinct domains report a durable copy. Readers
merge logs by **event time**, a timestamp the source supplies. Offsets assigned
on arrival play no part in read order.

```
        Iggy VSR (per partition)                     icecore mesh (per writer log)

 client ──► primary(P) ──prepare──► backup         client ──► any node ─┬─► WAL fsync (local)
              │ fsync  ◄─prepare_ok─ │ fsync                             ├─► peer B: WAL fsync ─► ack
              │ commit when quorum   │                                   └─► peer C: WAL fsync ─► ack
              ▼                                                          ack when `copies` domains durable
            reply                                                        (the third copy completes in background)
 failover: view change (≥ heartbeat_timeout)       failover: client retries the same bytes on another node
```

## Data model

| Concept | Definition |
|---|---|
| Writer log | `(stream, writer, epoch)`. A single writer owns it. A writer that restarts without its sequence state takes a new epoch. |
| Batch | Immutable, covers sequences `first_seq .. first_seq+count`, crc32c over the whole batch (`crates/wire/src/proto.rs`) |
| Identity | `(stream, writer, epoch, first_seq)`. A retry with identical bytes is idempotent. Any other overlap is a **conflict**, even if only the timestamp differs. |
| Event time | `u64` µs per event, used **only** for read order: `(event_time, writer, epoch, seq)`. Every node with the same content returns the same order. |
| Durability receipt | `Ack { status, copies, nodes bitmask, crc }`. `copies` counts distinct failure-domain labels holding an fsynced copy. |

## Components (all implemented, tested)

| File | What it does |
|---|---|
| `proto.rs` | Batch codec (zero re-encoding: client bytes go unchanged to WALs and peers), RPC framing, acks, control messages |
| `wal.rs` | One WAL per node with **cross-writer group commit**: a dedicated thread drains every queued append into one `write` + one `fdatasync`, up to a segment's room (16 MiB at most); with more than that queued, the groups are filled a tenant at a time in byte-fair turns (a tenant is a stream name's first part, a turn 64 KiB), so one tenant's backlog is not another's wait. One log a directory: the segment log locks `log/LOCK` (the operating system's lock, held as long as the log is open) before it reads or changes anything of it, so a second node given the data directory, in one process or another, refuses to start (after waiting 10 s for one in the same process to let go; `Node::shutdown` stops a node in place, its listeners, connections and WAL, so the next opens at once) and the first goes on. Recovery truncates a torn tail and fails closed on interior corruption. An I/O error fences the WAL. |
| `store.rs` | Index over the segment log: per-log `BTreeMap<first_seq, batch>` for the active segment, sealed segments' batches read from their index files (see below), reservation of pending ranges (concurrent duplicates coalesce), durable-only visibility, frontiers (`contiguous` prefix + `high`), event-time snapshot read |
| `node/` | Append = local WAL (`mod.rs`) ‖ replicate to one peer per other domain (`replicate.rs`, over the peer pool in `peer.rs`). **Early completion** at `copies`. Replicate is accepted only from authenticated peers and does not fan out further. Anti-entropy repair follows each peer's log from a cursor (`Control::Inventory`) and compares only the frontiers of the logs it wrote since. |
| `summary.rs` | Dormant streams' summaries and the store's checkpoint on disk (`<data_dir>/streams.redb`, see "Dormant streams"). |
| `rpc.rs` | Multiplexed request/response over one byte stream. The writer task coalesces frames. |
| `transport.rs` | TCP. |
| `client.rs` | `Writer` owns the sequence numbers. On a timeout, a transport error or an `Unknown` ack it retries the **same bytes** on the next node until a deadline. Failover sticks to the node that answered. |

Tests are in `private:crates/{storage,wire,node,cluster}/src` (unit) and `private:crates/cluster/tests/cluster.rs`
(multi-node over real TCP sockets). Run them with `cargo test`.

## What a node keeps in RAM

A node retains tens of millions of small batches (a market-data deployment keeps ~74 GiB per node, and
its producers flush one batch per writer log every 100 ms), so RAM per retained batch decides
whether it fits its pod. `private:crates/cluster/tests/memory.rs` measures it and fails past a budget.

| Kept in RAM | Why |
|---|---|
| Per writer log of a stream in RAM: its id (once, interned), `trimmed`, `contiguous`, `high`, and per sealed segment holding its batches their sequence range | Frontiers and repair answer from these alone, and `Expired` too but for a batch the log still holds below its floor (it is a duplicate: one index lookup); the ranges say which segment indexes a lookup must read |
| Per stream in RAM: its logs, its own retention floor, and per sealed segment its bytes, batches, events, newest append time and (a lower bound of) its oldest | Per-stream retention (bytes and age, oldest first) and the totals without reading the log |
| Per sealed segment: its totals over every stream, and per key in its index the key's place in the file and its run's start (8 bytes; the key itself is read from the index file) | Dropping a segment subtracts what dormant streams held in it without waking them; a lookup by key is a binary search over the file |
| Batches of the active segment, pending batches and their waiters | Appends, duplicate checks of recent retries and live subscribers touch only these |
| The segment log's index of the active segment | Appends and the tail |

Everything a node's memory grows with, what bounds each and what happens at the bound is in
[MEMORY.md](MEMORY.md) (requests in flight: `inflight_bytes`; what a connection may queue:
`CONN_OUT_BYTES`; the streams in RAM: `hot_streams_bytes`), with the scenarios that run nodes
under a memory limit.

Everything else is on disk. A sealed segment's index file (`seg-<id>.idx`, version 2) holds a
fixed-size entry per record in LSN order and the same entries grouped by key, each key's by
`first_seq`. Once a segment is sealed and every batch in it durable, `Store::absorb` (run with
retention) drops its batches from RAM, 4096 at a time: it gives the store's lock up between
slices, so an append (which takes that lock) waits for a slice, not for a segment's batches.
Between two slices the segment is partly moved, in LSN order: its batches below `cold_end` are
read from its index, the rest from RAM. A lookup of an older batch (a late retry, `has`/`get`,
repair's `FetchLog`, a cursor reading old data, retention by stream) reads, per segment whose
range covers it, that log's run from the segment's index: one read. A consumer replaying old
data (a cursor, a seek by time, the event-time read) does those reads on a copy of the stream's
metadata, without the store's lock, so it does not stall appends. Recovery streams the index
a chunk at a time and absorbs each sealed segment as it goes, so it never holds the whole
index either.

Measured (`tests/memory.rs`, 200k batches, heap per retained batch): 1092 B before this
layout, 338 B with interned logs and waiters only while pending, 6 B with sealed segments on
disk. The active segment's batches still cost ~340 B each: with 1 GiB segments and 2 KiB
batches that is ~170 MB, independent of retention.

## The write gate: refused before the disk is full

A write or an fsync that fails is fatal ("ack means durable"): the log refuses every later
write and the node exits for its supervisor to restart it (diskfull.feature). A disk that fills
up must therefore not be how a node finds out it is full. The write gate (`icecore_node::gate`;
the WriteGate model, `private:crates/models/src/gate.rs`) refuses new writes before then:

- a client's append, and a peer's fresh replicate of one (a new write here too), is refused
  while the data directory's volume has less than `disk_reserve_bytes` free (default: two
  segments, what a roll that finds no spare ready, its seal's index and the checkpoints take),
  as the node looks at it every 100 ms, less what was written since and what the writes
  admitted and not yet written will take (`count_pending`), or while the
  memory available is under `memory_reserve_bytes` (the cgroup's limit less what the node
  holds resident; default a tenth of the limit, none without one). The refusal comes before any
  side effect and is the answer a client retries (`Unknown`, no copy: the SDK fails over and
  retries until its deadline); the origin of a refused replicate answers its client `Unknown`
  as for any copy short, so an ack still means `copies` durable copies (`short_is_unknown`);
- repair and a hand-off's copies (of what is acknowledged already) pass the gate, and wait
  only if their copy would leave less than half the reserve, counted as an admission is
  (`repair_floor`): what is under it is for retention, which
  needs room to copy forward and write its checkpoint;
- retention and deletes are never refused, and free what reopens the gate.

The model checks that no write finds the disk full while another writer on the volume takes
no more than the margin between the reserve and the floor (`MC_gate`), and that each rule is
needed (a config without it fails). Write caching (`flush_delay_ms`) changes nothing here: a
batch's room is taken when it is written, not when it is synced. `/metrics` says whether the
gate is closed and what it refused, by resource (`icecore_write_gate_closed`,
`icecore_write_gate_refused_total`). `0` turns either half off. A volume that says no size (a
filesystem with no statfs, as some FUSE ones: 0 blocks) is not known, and neither is memory
with no figure for it: that half of the gate stays open, never closed on what it cannot
measure, `icecore_write_gate_unknown` says so, and for the disk the node warns at its start (found by the
Jepsen suite on LazyFS, where a volume of 0 bytes closed the gate for good).

## Dormant streams

A stream's metadata in RAM costs ~1.6 KB (its logs, their frontiers, its totals per segment), so
a node of millions of streams that each write now and then would hold them all (the design notes,
F12). A stream nobody uses leaves RAM instead and is a summary on disk until it is used again.

**When.** At the end of each retention pass (`Node::apply_retention`, every 10 s), after the
checkpoint below, a stream leaves RAM (`Store::evict`) if it has no batch in RAM (all of its
batches are in absorbed segments, none pending) and its summary on disk is current, and either
nothing used it for `dormant_after_ms` (default 10 minutes: past the dedup window) or the
streams in RAM cost more than `hot_streams_bytes` (default 256 MiB, least recently used first).
Between passes the node looks every 100 ms (`Node::relieve`): once the streams in RAM cost
more than `hot_streams_bytes` it absorbs, writes the checkpoint and puts the least recently
used ones out, so the budget holds while streams are written or read faster than a pass comes
round (a million streams read in random order, a repair). Streams with a batch in RAM (the
active segment's) cannot leave: MEMORY.md, finding 5.
A use is an append, a read (cursor, seek, `get`, event-time read) or a live feed's poll;
retention, repair and metrics wake a stream without counting as one. No stream leaves RAM while
a checkpoint is in flight. A market-data deployment's 62 streams are written every 100 ms: none leaves.

**What stays in RAM per dormant stream: nothing** of the store's (its log indexes are reused),
plus 8 bytes per sealed segment holding its batches (that segment's key table) and its dedup
ids until they expire (`dedup::Streams::sweep` drops a stream's index once it saw no id for a
window). Measured by `tests/dormant_memory.rs`: 37 B of heap per dormant stream, 2,649 B
before.

**On disk.** One redb database per node (`<data_dir>/streams.redb`; redb was already a
dependency of the workspace, pure Rust, copy-on-write pages, its commit atomic; quick repair is
on, so a crash costs no walk of the file). Table `streams`: per stream one value in this crate's
format (`summary::encode_stream`: version byte, numbers as LEB128, CRC-32C; 62 bytes for a
stream of one log in one segment): its retention floor and bytes, per
absorbed segment its totals and age bounds, per writer log its frontier (`trimmed`, `contig`,
`high`, out-of-order flag) and its sequence range per absorbed segment. Table `meta`: the
checkpoint (`summary::Checkpoint`): `cold_end` and `contiguous`, the LSNs of the batches in RAM
(as runs), the node's floor and totals, the totals per absorbed segment, the dead and forgotten
LSNs, repair's position in each peer's log, and this node's boots. Table `retired`: per writer
log that holds nothing any more, by its key, its frontier and the LSN its stream was given up
below then (`summary::encode_retired`); it leaves its stream's summary and RAM at a checkpoint,
in the same transaction, and comes back when something names it (`Inner::restore`,
`Retire` (`private:crates/models/src/store.rs`)). A summary that has such logs is version 6. A version
mismatch refuses to open, loudly. redb over index files or a file per stream: millions of small values updated in
place with crash safety is what a B-tree with copy-on-write commits does; index files are
written once per segment, and a file per stream is millions of inodes and fsyncs.

**Waking** (`Inner::wake`): one read of the stream's summary (a cached read-only table, ~0.5 µs
from the page cache), no index read. What retention did meanwhile catches up then
(`Inner::reconcile`: whole segments dropped since go, as `drop_segment` did to the streams in
RAM; a floor inside a segment wakes every stream first). Any operation that needs the stream
wakes it, under the store's lock: reserve, dup and conflict checks, `has`/`get`, cursors,
`cursor_at`, `read`, `live_start`, `log_batches` (repair), `frontier`, retention by stream, the
cleaner's copies. `tail` reads a dormant stream's floor from its summary without waking it;
`frontiers(None)` and `live_start(None)` (every log: `Status`) read every summary.

**The checkpoint** (`Store::begin_checkpoint` under the lock, `end_checkpoint` without it):
once per pass, and before a pass drops segments, so it always covers the log past the first
LSN. Each changed stream's summary as RAM holds it (its batches in RAM counted), the checkpoint
above, and in between the log syncs what it covers (write caching: the checkpoint never counts
a batch a power loss can take). A failed write marks its streams changed again.

**Restart** (`Store::open`): the checkpoint, the segments dropped since subtracted, then the
batches in RAM at the checkpoint put back (counted already), then the log from `cold_end` on
replayed: a record below `contiguous` not in RAM was forgotten (skipped), one past it is new
unless dead or forgotten. Streams the replay does not touch stay dormant: the start reads the
log's tail (the unabsorbed segments), not every stream (`a_restart_does_not_rebuild_dormant_
streams_so_it_costs_the_same_for_more_of_them`). The log's own open still checks each sealed
index file (its CRC and key table: a few bytes per stream). A data directory without
`streams.redb` is rebuilt from the whole log; one that still has the `floors` file of a node
before the streams database is refused (`PCF1` is no longer read).

**Repair** follows each peer's log instead of comparing every log's frontier: `Control::Inventory
{from, max, incarnation}` returns the frontiers of the logs with a record at LSNs `from..` (at
most `max` records), and the follower fetches where the peer holds sequences it lacks. The
request's `format` asks for the answer in binary (`Inventory::encode`, PCI1): as JSON it cost a
node more than all its other control traffic at 50k streams. An ask without it (a node before it,
which read JSON) is refused, and so is an answer in JSON. A pass
costs what the peer logged since the last one; a caught-up pass wakes nothing. The cursor is in
the follower's checkpoint (a new data directory follows every peer from its start). A peer may
lose an unsynced tail in a crash and log other records at those LSNs: it keeps its boots
(incarnation, where its log ended at the open) and answers a follower of an older boot from the
lowest open since (`Store::rejoin`, `Inventory` (`private:crates/models/src/mesh_a.rs`)). `Status` still lists every log
(reading every summary): nodes no longer poll it.

**Metrics**: `icecore_streams_hot`, `icecore_streams_dormant`, `icecore_stream_loads_total`,
`icecore_stream_evictions_total`, `icecore_stream_load_microseconds_total` (its rate over the
loads' is the mean load time); `Status` has `streams_hot` and `streams_dormant`.

**Config**: `dormant_after_ms` (default 600,000), `hot_streams_bytes` (268,435,456),
`summary_cache_bytes` (redb's page cache, 67,108,864). For many streams: keep the defaults, and
size `segment_size` so the active segment's batches fit RAM (they stay until sealed: ~340 B each).

Tests: `store::model_dormant` (a twin store, see spec/README.md), the `dormant` reruns of the
store's tests (every stream out of RAM after every batch and before every query),
`absorbed_segments_answer_every_query_as_ram_does` and `a_batch_copied_forward_answers_every_query_as_before`
(also dozing and restarted from the checkpoint), `tests/dormant.rs` (wakes, crashes at every
failpoint of a pass, appends racing evictions, restart cost), `repair_follows_a_peers_log_and_wakes_only_the_streams_it_wrote_to`,
`node::props_cleaner` (dozing), and `features/dormant.feature` (3 nodes, a restart, a replaced
node).

## Recovery: what a start does, what it costs, what it says

A node serves once `Node::open` is done. Its phases, in order, each single-threaded:

| Phase (as logged) | What it does | What it reads |
|---|---|---|
| `log segments` | `Log::open`: every sealed segment's index file (its CRC and key table), then a scan of the active segment | The index files (about 80 B a batch) and the active segment (up to `segment_size`) |
| `streams database` | Opens `streams.redb` and its checkpoint | A few pages |
| `index replay` | `Store::open`: the log's index from the checkpoint's `cold_end` on (the unabsorbed segments); without a checkpoint, all of it | 40 B a record and its key; a segment's by-key run for a log once to learn its sequences (and once more when a writer's frontier walks through it), and only for a log whose batches arrived out of sequence |
| `deletes` | Applies the deletes the log still holds, again | Their records |
| `compacted replay` | Each compacted stream's batches the log holds (and the positions') | Those batches |
| `dedup window` | The batches appended within `dedup_window_ms`: their dedup ids (none with dedup off, the default) | Those batches |

The checkpoint is written at the end of each retention pass and at the end of a start. A node
killed while it starts has written nothing but that last checkpoint, whole or not at all (one
redb transaction): the next start begins where this one began, with the same checkpoint,
whichever build wrote it (a checkpoint and summaries of an older format version are read, and
stay until the new ones are committed). The work of the start that was killed is not kept.

**What it costs** (measured 2026-11-23 on this repository's build machine: 4 shared cores of a
2.1 GHz Xeon, release build, page cache warm; a 2.0 GiB log of 600,000 batches of 3.4 KB, the
batch size of the staging log of an earlier change, 2,000 streams, 256 MiB segments). CPU time, not
wall time: the phases use one core, so on a pod limited to one CPU the wall time is the CPU
time or more, plus the disk's time to deliver the bytes read when the page cache is cold.

| Start | CPU | Bytes read |
|---|---|---|
| From a checkpoint, nothing in the dedup window | 0.08 s per GiB of log, plus the active segment's scan | The index files and the active segment: 0.07 of the log's bytes here |
| The index replay of a whole log (no checkpoint) | 2.3 s per million batches (0.7 s per GiB at 3.4 KB a batch) | 41 B a batch more |
| The dedup window | 1.4 s per GiB of batches inside the window | 1.03 times those bytes |
| The compacted replay | not measured apart: it reads and parses its batches as the dedup window does, without hashing them | Those batches |

For the 78 GiB, 24 million batch log of an earlier change that is about 6 s for a start from a
checkpoint, 55 s of CPU more for a whole-log replay, and the dedup window's (5 minutes of
ingest) on top: a start of one to two minutes on one core, as the node that got through
measured (1.5 minutes).

A log whose writers' batches arrived out of sequence (a node that was down takes what it
missed from its peers while new batches of the same writers arrive) cost far more before
an earlier change was fixed: each late batch read the by-key index run of every later segment, 368
times the log's bytes for a fifth of the batches late (472 s against 1.3 s for a million
batches). The replay now knows the sequences it has met (`Inner::seen`) and reads a segment's
run for a log once to learn them, and again only where a frontier walks through it
(`store::model_replay`).

A node killed during a retention pass, after it logged its copies and before the pass's
checkpoint, replays each copy against its original, still in the log (a duplicate: the first
is kept, and the next pass copies it again). Each copy read its log's run in the original's
segment again: n copies of a log's batches in one segment cost n reads of that run, n² records,
at the next start, and again at each start a probe killed (an earlier change). The replay
keeps the runs that check reads (`Inner::ran`), so a pass's copies read each original's run
once.

**What it says.** Every phase logs a line when it is done, and a line every
`recovery_progress_ms` (default 5,000; 0: none) while it runs, from a thread of its own:

```
INFO icecore_mesh::store: recovering phase="index replay" done=12058624 total=24056415 unit="records" per_s=431022
INFO icecore_mesh::store: recovered phase="index replay" steps=24056415 unit="records" ms=55817
INFO icecore_mesh::node: recovered log node=2 batches=24056415
```

`per_s` is the rate since the line before, so a phase that stalls says 0.

**Probes.** The metrics port (`listen_metrics`) listens from before the recovery
(`Node::start`):

| Path | While the node recovers | Once it serves | Storage fenced |
|---|---|---|---|
| `/live` | 200, `recovering: index replay: 12058624 of 24056415 records` | 200, `ok` | 503 |
| `/health` | 503, the same body | 200, `ok` | 503 |
| `/metrics` | 503, the same body | the metrics | the metrics |

`/health` keeps its meaning: 200 only from a node that serves. On Kubernetes
(`private:deploy/k8s/icecore.yaml`): the readiness probe asks `/health`, so a recovering node gets no
traffic, and the liveness probe asks `/live`, so a node is restarted when its process answers
nothing or its storage is fenced, and never for how long its recovery takes. No startup probe
is needed and none has to be sized: a startup probe can only wait for a success, so it cannot
tell a long recovery from a dead node, which is what `/live` answers. Where a startup probe on
`/health` is wanted all the same, size it from the table above for the largest log the node
may hold, with a whole-log replay and a full dedup window, on the pod's CPU limit, times two.

Tests: `store::model_replay` (a replay in chunks of any size against one that keeps the log in
RAM and against the live store; the index reads of late batches), `store::props_recovery`,
`node::props_recovery`, `summary::props` (a start killed at any step), the storage log's
`props::an_open_counts_the_segments_it_opens_of_those_listed`, and `features/recovery.feature`.

## The segment cleaner: each stream keeps its own retention

A node keeps every stream in one segment log, and its byte cap (`retention_bytes`) drops the
oldest sealed segments. Without more, a stream far below its own budget (a Kafka topic's
`retention.bytes` / `retention.ms`, `StreamConfig`) loses its history at the node's time horizon
(cap / total ingest rate), which high-volume streams set. A Redpanda topic keeps its own
retention whatever the others write. So before the node drops segments, it copies forward what
streams still retain in them (`Node::apply_retention`):

**Size the node's cap at twice what its streams may retain, or more.** The copies land at
the head of the log among new batches, so what streams retain there is dropped and copied
again each time the cap comes round to it, and the copies go through the WAL thread that
appends go through. A stream that may retain most of the cap has the node rewrite its log
many times over: in a backlog run (its script, `copy_forward_stall.sh`, is not in this repository) (1 GiB cap, 20 minutes, 3 nodes of
one CPU) a stream retaining 0.9 of the cap had each node copy 8 GB, the volume doubling
toward 3 GB in two minutes, with a client p99 of 0.3 to 0.8 s; at half the cap each node
copied 1.6 GB, flat at about 190 MiB in two minutes. A node whose streams' byte caps add up
to more than half of its own says so at its start (`NodeConfig::retained_share`; streams kept
by age alone, and the many streams of a class, are not in that sum: what they retain is not
known at the start, and the node says so in its log the first time it cuts one, once a key).

**`copy_ratio` bounds the copies instead, at the cost of what streams retain** (1 when
unset; 1e18 or more, such as `1e300`, is no bound; `Node::copy_room`;
CopyBound (private:crates/models/src/store.rs)). The node holds a credit to copy: each byte it takes in adds
`copy_ratio` to it, each byte it copies takes one from it, it is never
more than the node's cap, and a node starts with all of it (a delete's rewrite, which copies
what it dooms whatever the credit, takes nothing from it). A pass copies no more than the
credit; what streams retain in the dropped segments past that is not copied. So over any
stretch the node copies at most `copy_ratio` times what it took in, and a cap's worth: at 1
it writes each byte at most once more; at 0 it copies a cap's worth after each start and
nothing after. (In
a backlog run (its script, `copy_forward_stall.sh`, is not in this repository) with 0.9 of the bytes retained and `COPY_RATIO=1`, a
node copied 2.5 to 2.7 GB in 20 minutes: 961 MiB in minutes 14 to 16, then 99 and 42 MiB in
the two windows after; the run does not say how much of that fall is the bound's. An earlier
form of the rule, with the credit counted since the node's start and no cap on it, copied
3.5 GB.) What an operator gives up:

- **Streams are cut short of their retention, and by more than the excess.** The credit is
  the node's, not a stream's: when it is short, the stream cut is the one retaining the
  most among those with batches in the segments that pass drops, which may be a small one
  whose copies happen to lie there while a large one used the credit up. And a stream is
  only ever cut from its oldest batch on (`Node::fit`, `Store::cut`), and its oldest batches
  are its earlier copies, near the head, not the ones in the segment being dropped: it
  falls back to about what one turn of the log holds of it, and grows again as credit comes
  in. `icecore_retention_forced_total{stream}` counts the cuts.
- **What fits depends on the ratio.** A stream of share `s` of the cap has `s` of the cap
  copied each time the log turns over, while the node takes in `1 - s` of it: the copies
  fit while `s <= copy_ratio / (1 + copy_ratio)`: half the cap at 1, a third at 0.5, a
  fifth at 0.25, with no margin at the bound. The start-up warning goes by that share. That
  streams under it are not cut is observed (the model's cases at a ratio of 1, a quarter of
  the cap, through a restart; the node tests), not proved for every mix of streams.
<!-- agents -->
- **An extents class is cut only where an arena starts**: by age, to the batch the cut
  would stop at, keeping that batch's arena whole (`trim_arenas`), as its own age limit
  does. A stream whose arena cannot be cut short of its start is passed over that pass,
  and the log is over the bound by it.
<!-- /agents -->
- **Each node cuts by its own credit**, so the copies of a stream differ more than they do
  already. A cut raises the log's floor, so repair does not bring the batches back.

Not built: copies in segments of their own and a drop of the emptiest segment, which would
remove the rewriting and so the trade (an earlier change). Modelled first (`CopyBound` (`private:crates/models/src/store.rs`),
`MC_copybound_emptiest`): at a stream retaining 7 of a cap of 8 it copies no more than the
node takes in and cuts nothing, where the oldest-first drop copies more. It drops segments
from the middle of the log, which the storage log, a writer log's floor and repair do not
allow yet.

1. Each stream's own retention runs first: it forgets the stream's oldest batches, oldest first
   by (append time, sequence, LSN), logically (`Store::trim_stream`).
2. The node takes the segments its cap (and age limit) drops, absorbed ones only, and as many
   more as the copies need room for: after the copy and the drop the log is within the cap.
3. What a stream with a retention of its own still retains in those segments is copied: read
   from the old segment, appended at the head as it was (`Wal::copy`: key, sequence range,
   checksum, append time and payload unchanged, so only the LSN changes), in groups of at most
   4 MiB, each its own write to the log. Appends go on between the groups: a group is a job
   of the WAL thread like any commit group, taken after the appends queued before it, and the
   next is sent only when it is written. An append waits for at most one of them (measured:
   15 ms a group, `private:results/copy-forward.md`).
4. The store takes each copy in place of its batch (`Store::moved`): the old record is never
   served again, and the copy is in RAM until its segment is sealed and absorbed.
5. The node syncs the log (write caching: the copies were not synced yet) and only then drops
   the segments, and the store forgets what went with them.

What a pass does under the store's lock, which every append takes, does not grow with what a
segment holds (an earlier change: at a capped log each pass stopped appends for as long as it took to
move a segment's batches out of RAM, to read the index runs of what streams retain in the
dropped segment, and to read every log's run again before the drop: 0.1 to 0.25 s each at
512 MiB segments of 373k batches). The index runs are read without the lock, a log's at a time,
and filtered under it (`Store::retained`, `Store::vacate`); the batches leave RAM a slice at a
time (`Store::absorb`). Measured after it: the longest wait for the lock in a pass is 20 to
40 ms (`private:results/copy-forward.md`).

What an operator can size. A log's run in one segment is still filtered in one hold (no I/O),
and a roll still writes the sealed segment's index on the WAL thread, with the log held: about
0.3 s for 373k records (1.2 s before an earlier change), during which no append is acknowledged. Both grow
with the records a segment holds, so a smaller `segment_size` bounds them (the copies of a
pass do not: they are written in 4 MiB groups whatever the segment). `icecore_append_seconds`
shows an append's wait, `icecore_retention_seconds` the pass, and
`icecore_retention_copied_bytes_total` what it copied.

Streams without a retention of their own keep what the node cap leaves, as before. A compacted
stream is not copied: it keeps its newest value per key in its snapshot, as before. The node's
age limit (`retention_ms`) stays a ceiling: nothing older is copied.

**Identity.** A copy is the same batch: identity `(stream, writer, epoch, first_seq)`, bytes and
append time. Cursors, `read_cursor`, `cursor_at`, the event-time read, `has`/`get`, frontiers and
repair key on identity and sequence and answer as before (`store::tests::a_batch_copied_forward_answers_every_query_as_before`).
Peers see the same frontiers and bytes, so repair fetches nothing. A live feed drops a batch below
its log's next sequence, so it never pushes a copy again; a replay delivers each batch once
(`a_batch_copied_forward_is_not_new_to_feeds_or_peers`). A stream trims oldest first by append
time, which a copy keeps, so a copy does not outlive the batches logged after it. Append times
never go back (the WAL stamps the later of now and the newest time it gave, seeded from the log),
so a clock stepped back does not put a new batch below a stream's trim floor. A cursor read
holds a log's batches that a copy put ahead of their predecessor, and a seek by time takes each
log's lowest sequence logged at or after the time.

**Crash safety.** The old record stays until the copy is on stable storage: the copy is appended
through the log like any group (fsynced, or under write caching synced before the drop), and the
segment is dropped only after that. A crash before the sync leaves the old record (and maybe the
copy); one after the manifest names the drop leaves the copy. Recovery keeps the first of two
records of one identity with the same checksum, so a batch logged twice is kept once, and the
next pass copies it again and drops the old segment. What a stream's own retention forgot stays
forgotten across a restart: a copy of it can outlive the segments of its next batches, so each
stream's floor (append time, sequence, LSN) is written to `<data_dir>/floors` (format `PCF1`,
CRC-32C; a temporary file, fsynced, renamed, then the directory) before a pass drops segments,
and restored when the node opens (`a_restart_does_not_bring_back_what_a_stream_s_retention_forgot`).
The streams' floors are now in their summaries (the checkpoint before the drop writes them); the
`floors` file is no longer read, and a rebuild beside one is refused, naming it
(`a_rebuild_beside_a_floors_file_is_refused_naming_it`). Tests: `a_crash_anywhere_between_copy_and_delete_keeps_every_retained_batch_once`
(storage failpoints at the copy's fsync, the sync before the drop, before and after the manifest
write).

**Bounds.** Copying never takes the log past the cap: the node drops as many segments as the
copies need room for (a group's bytes plus a segment header per group, at most). If what streams
retain exceeds the cap, the cap wins: it cuts the oldest batches of the stream furthest over its
share (the cap divided equally among the streams with a retention of their own: the one retaining
the most bytes, down to the next one, then both), counted in
`icecore_retention_forced_total{stream}`. A sealed segment not absorbed yet (it holds a batch not
marked durable yet) waits a pass; its bytes take no room from the copies, so the log can be over
the cap by them for that pass, but nothing retained is cut for them. A retained record that does
not read back (a checksum failure) goes with its segment, logged, as before copying: the pass
goes on and the cap keeps dropping. Copy volume per pass is at most what streams retain in
the dropped segments, written in groups of at most 4 MiB, so no write holds the log longer than
an ordinary group. Steady state, a retained batch is copied once per turnover of the log: copy
volume is about what streams retain beyond the newest segments per cap's worth written. Metrics:
`icecore_retention_copied_bytes_total`, `icecore_retention_copied_batches_total`,
`icecore_log_bytes`.

RAM: the copies of a pass stay in RAM as the active segment's batches do, until absorbed; the
old records' LSNs are held until their segment is dropped (the same pass).

## Stream classes: retention for streams no config names

A stream per session cannot be named in a node's config. A `streams` key ending in `*` is a
**class**: it configures every stream whose name starts with what is before the `*`
(`"acme/*": {"retention_ms": 2592000000}` is every stream named `acme/...`). One function decides
(`NodeConfig::stream`): a stream's own entry, else the class with the longest prefix it starts
with, else none. No class covers a stream named `__...` (the node's own, such as reader
positions). A class cannot be `compacted` (a compacted stream's newest values are kept in RAM
per configured name): the node refuses to open.

A class may have millions of streams, most of them idle on disk, so nothing walks them:

| When | What is trimmed |
|---|---|
| Every retention pass | The streams in RAM (`Store::streams_in_ram`). A stream grows only by appends, which put it in RAM, so every stream over its bytes is among them |
| When the node starts | The streams its replay loaded, before the start's checkpoint covers them (`Node::open`). After that checkpoint a restart replays nothing of them, so one left over its bytes would sit on disk, out of every pass's sight, until it is read or written (a counterexample of `props_cleaner`: a crash between a start and its first pass's checkpoint) |
| Before a read is served (`Node::expire`: a cursor read, a seek, the event-time read, a fetch of one log or by batch ids, a live feed of one stream) | That stream, loaded if it was idle, to its bytes and its age limit. Nothing past a stream's age limit is served, whether a pass saw it or not. This holds for a stream named in the config too |
| Before the node cap drops a segment (`Node::class_streams`) | The class streams with batches in that segment, which its index names. What they still retain is copied forward like a named stream's |

A trim with nothing to forget reads no index and walks no batches (`Store::trim_stream`): the
stream's bytes, the oldest each absorbed segment still holds of it (where the last trim
stopped) and a bound on the oldest of its batches in RAM are kept, so a read pays for expiry
only when something expired. It does take the store's lock once more than before.

A read's trim runs on the reader's task, so it can forget a batch between the cleaner's check
that the batch is still retained and the end of its copy's write. The store takes such a copy as
a record it never serves (`Store::moved`; `Cleaner` (`private:crates/models/src/store.rs`)), where it used to require
the batch to be there.

Limits.
- **Size the node cap above what the classes retain.** A named stream over the cap is an
  operator's choice; a class gets there by its tenants writing. When streams retain more than
  the cap, the cap wins as before, cutting the stream furthest over its share, but then every
  pass takes every absorbed segment, loads every class stream in them, cuts in a loop that is
  quadratic in the streams being cut, and rewrites what is left. Nothing limits what a class
  holds in all (a per-class quota is not built): watch `icecore_retention_forced_total`.
- The cleaner reads the whole index of each segment it is about to drop for the class streams
  in it, and loads each of them (about 1.6 KB of RAM until the pass ends). `icecore_retention_forced_total` counts a class's cuts under the class's key, one
series however many streams it has.

Tests: `node::props_classes` (the lookup against the rule; every read of an idle stream past its
age limit; a pass that loads no idle stream; the metric), `node::props_cleaner` rerun with the
streams' retention from classes, `store::model_trim` (a trim against a reference, and asked
again it reads nothing), `store::tests::a_trim_with_nothing_to_forget_reads_no_index`,
`a_batch_forgotten_while_its_copy_was_being_written_is_never_served_and_holds_nothing_up`, and
`features/storage.feature` (3 nodes, a class stream through the node cap).

## Deleting a stream

`Control::Delete {stream}` (`Client::delete`) deletes every writer log of the stream there is, on
every node, for good. It needs a token that may write the stream. The design was model-checked
before it was built (`Delete` (`private:crates/models/src/mesh_a.rs`)), and three of its rules are there because the model
found what goes wrong without them.

**A delete is an epoch floor.** A writer log is `(stream, writer, epoch)`. Deleting a stream sets
its floor: every writer log of it with a lower epoch is deleted, on a node that was down during
the delete too. A list of what to delete could not say that: a node that was down holds logs
nobody listed. A writer whose epoch is at or above the floor writes a new stream of the same
name; one below it is refused.

**The floor** (`Node::delete_stream`, `delete_floor`) is just above every epoch that enough
nodes hold of the stream for one of them to hold any batch acknowledged on two (2 of 3;
frontiers outlive their batches, so a log deleted before still counts), and no lower than the
floor the stream already has. A node that cannot ask that many refuses the delete. The delete
returns the floor; 0 means no node asked holds anything of the stream, and nothing was deleted.
The floor does not come from a clock: an epoch is its writer's choice (the SDK takes its clock
in nanoseconds, the harness milliseconds, a counter works as well), and a floor at the node's
clock would shut out every writer with lower epochs for good, and every new one for as long as
the node's clock is ahead of the writer's.

**It replicates as a record.** The delete is an event of the node's own stream `__floors`
(`store::FLOORS`: a version byte, the epoch, then the stream's name), replicated and repaired
like any batch. The delete returns once each node the accepting node replicates to (one per
failure domain) has applied it (a reader asks any node, and one a moment behind would still
serve the stream); with one of them down, once a majority has, and repair brings the rest
along. Only nodes write `__` streams: a client's append to one is refused (`Node::handle`), so a
floor is only ever what `Control::Delete` computed. Each node applies it when the record becomes
durable there (`Inner::settle`, under the lock the record is indexed under):

| Rule | Where | Without it (the model's counterexample) |
|---|---|---|
| Forget what the node holds of the logs below the floor: batches in RAM, in absorbed segments, of a stream out of RAM | `Inner::set_floor` | |
| Refuse a batch below the floor when it is handed to the node: a client's retry, a replica, a repair (`Reserve::Expired`) | `Store::reserve` | the client is not told (`MC_delete_norefuse` with the next rule also off: a peer that was down hands the stream back) |
| Drop a batch below the floor when it becomes durable: one reserved before the floor arrived | `Inner::settle` | `MC_delete_norecheck`: the batch is indexed after its log was deleted |
| A restart settles what it replays as when it became durable; the floor is in the stream's summary with its totals, so a restart finds both or neither | `Store::open`, `StreamSum::epoch_floor` | `MC_delete_noreapply`: the log brings the batches back |
| A batch that replaces another under its identity (repair) is settled like any other | `Store::replace` | `MC_delete_noresettle`: the replacement, written across the delete, is indexed |
| A start applies again the delete records the log still holds | `Store::reapply_floors` | a node that stored a record and did not apply it (its stream's summary did not read; a node of a version before deletes) serves the stream for good: the record is below its checkpoint |

**What the node keeps outside the log goes too** (`Node::forget_deleted`, when the record becomes
durable and at a start): a compacted stream's newest values from the deleted writer logs (in RAM
and in its snapshot), and the stream's dedup ids, so an event of the new stream of the name is
not dropped as a duplicate of a deleted one.

Nothing below a floor is served, by rule, not by a list of what was forgotten: `Inner::run` (reads
of absorbed segments), `Inner::live` and `Store::tail` (a stream out of RAM: from its summary)
check the stream's floor.

A deleted stream costs its summary on disk (the floor, and its logs' frontiers) and nothing in
RAM once idle. The summary's format is version 3 (now 8); a summary of version 2 or 3, which no
release kept since writes, is refused naming its format (`summary::OLDEST`). A node rewrites a
summary only when its stream changes, so a data directory from before an earlier change can still hold
dormant streams' summaries of 2 or 3: each is refused when its stream is read, and a walk of
every summary (repair's inventory, retention's cut) visits the rest and logs each it passed
over (`Db::each`). Remove `streams.redb` before upgrading such a node: the start rebuilds
every summary from the log in the current format. (From format 11 on, `streams.redb` also holds
the owned streams' fences and a cluster's adopted list, which no log rebuilds: a node with
either is replaced empty instead, and a rebuild that finds owner logs is refused.)

Limits.
- **Bytes stay on disk until their segments are dropped** (the node cap or age limit): a delete
  is logical, like a retention trim. Nothing of them is served or copied forward.
- **A node away longer than its peers keep the delete's record** (the log's retention) does not
  learn of it from repair, and goes on serving what it holds of the stream. Its peers refuse
  what it offers. Replace such a node empty.
- **A node rebuilt from its log, or a new one**, knows the floors whose records the log still
  holds, and no older one: it would take a deleted writer log back from a node of the kind
  above. Its peers never serve it.
- **After a disk loss**, the nodes asked may not hold an acknowledged batch's log, and the floor
  can fall below it (`MC_delete_lostdisk_acked`), as `Client::end` can be short then.
- **A batch acknowledged on one node alone** (`copies` 1), of a writer no other node has seen,
  on a node that is down during the delete, is not covered: its epoch is not below the floor.
- **A writer in flight during the delete** whose epoch no node asked has seen yet writes the new
  stream, not the deleted one.
- **Readers' positions in the deleted stream stay** (`__positions`): they name writer logs that
  no longer exist, and cost their bytes until positions expire (planned with bounded metrics).
- **A node whose summary of the stream does not read** (a failing disk) does not apply the
  delete, and says so in its log: a floor written without the summary would lose the stream's
  logs. An index that does not read leaves its batches' bytes counted until the segment is
  dropped; nothing of them is served.
- A writer log with the last epoch (`u64::MAX`) cannot be deleted, and after a delete of one
  with the epoch before it no writer can use the name (every epoch is below the floor). A
  node refuses a client's batch under the last epoch (`client_refuses`), so only
  a log written before that refusal can hold one. The
  node's own `__` streams cannot be deleted.
- An event of `__floors` with a version this node does not know deletes nothing here, and is
  logged: upgrade every node before a newer one writes a newer version.
- The Go client has no `Delete` yet.
- **A delete goes to one node at most** (`MeshClient::once`: the frames gateway, the Rust SDK,
  a node passing it on; `deletes/Asked`, rule Once). Applied again after its answer was lost,
  it would also delete a writer that started in between. A node that was sent it and did not
  answer makes its outcome unknown; `Control::Floor` (the SDK's `deleted_below`) says whether
  it took effect: the stream's floor rose since before it was sent. The Rust SDK asks it of
  another node itself. The node may apply it later (it was slow, not gone).

Tests: `store::model_delete` (against a reference, through the floors' stream, with streams
leaving RAM and restarts), `store::model_dormant` (deletes on the twin stores),
`summary::props` (version 4 still reads, 2 and 3 are refused), `node::props_delete` (the floor; one node, a restart, a
scoped token), and `props_delete` in `tests/cluster.rs` (3 nodes over TCP: a node down during
the delete, a node alone).

## Tenants: scoped tokens

A node knows three kinds of token (`NodeConfig`):

| Token | Config | Its holder |
|---|---|---|
| Unscoped | `token` | Any request a client can make, on every stream. Peers present it too unless a peers' token is set |
| Peers' | `peer_token` | A peer: it replicates and repairs. Set it wherever scoped tokens are given out, so the unscoped token no longer makes a peer |
| Scoped | `tokens: [{token, prefixes, read, write}]` | A tenant: it reads, writes or both, only streams whose name starts with one of its prefixes |

A connection's `Hello` decides who it is for good (`Node::authenticate`): a `node_id` with the
peers' token is a peer; without one, the unscoped token or a scoped one is a client. Every
configured token is compared, each without stopping at the first byte that differs, so a miss
takes as long as a hit (a token's length is not hidden).

A config that would not confine a token is refused when the node opens, so its mistakes fail
closed: an empty token (anyone's), a peers' token that is the clients', scoped tokens without a
peers' token (the unscoped token would make a peer), a scoped token that is empty or another
token, an empty prefix (every stream: that is the unscoped token), and a field of a token
mistyped (`"writes": false` is not a token that reads and writes). A prefix is a prefix of
bytes: `"acme"` also reaches `acmecorp/...`, so end it with the separator (`"acme/"`).

What a request needs is decided in one place (`need`, `Node::allow`), where requests enter
(`Node::handle`, `Node::push_loop`, `Node::many_feed`):

| Request | Needs |
|---|---|
| Append | to write the batch's stream. A refusal is a `Rejected` ack before any side effect, so the client does not retry it on the other nodes |
| Cursor read, seek, event-time read, a log's batches, latest values, a group's position and its commit, a live feed of one stream | to read that stream |
| Status, repair, a fetch by batch ids, a peer's inventory | the unscoped token or a peer |
| Replicate | a peer (as before) |

A scoped token never reaches the node's own `__` streams (reader positions), whatever its
prefixes. Reader groups are scoped by the stream they are on: a group's name is not a secret.

**A commit is a write a reader makes.** A token that may only read still commits its position,
and a position is durable, replicated, kept in RAM on every node and removed by no retention.
So a commit is bounded: a group's name is 1 to 255 bytes with no NUL, a position is at most
1 MiB encoded, and a scoped token's position names only writer logs its stream has on the node
(it holds no more than the stream's writers put there; a stream nobody wrote takes no commit).
These are checked before the commit takes its number in the node's log, so a refused commit
leaves no sequence nobody wrote. The number of groups on a stream is bounded by time where the
stream has an age limit: a position older than that expires ("Metrics and positions that do not
grow with the sessions", below). On a stream without one, nothing removes a group nobody reads
with any more.

**`/metrics` is not behind a token.** It is plain HTTP on its own port (`listen_metrics`) and
names reader groups and streams with their lag (per class, for a class's streams): bind it where
only the operator's scraper reaches. Names are a client's to choose, so they are escaped as
label values (`label`): a quote or a newline in a group's name stays inside its label.

A connection carries at most 1024 live feeds (`MAX_FEEDS_PER_CONN`): a feed is a task that walks
the node's log for as long as the connection lives, and the next one is refused.

Not built: tokens issued, expired or revoked without a restart (they are static config), quotas,
and TLS; the token crosses the network in the clear, as the shared one did.

Tests: `node::props_tokens` (the scope rule as a property; every request kind's need; who a
connection is, with and without a peers' token; each way in, inside and outside a scope) and
`props_tokens` in `tests/cluster.rs` (3 nodes over TCP; the feeds a connection carries), and
`features/tokens.feature` (real node processes: a tenant within its prefix through a node's
restart, and refused everything outside it).

## The control plane: tenants and keys as the cluster's own state

With `control: true` in every node's config, the nodes keep the tenants and their keys among
themselves (service plan, C1 and C2; `control.rs`, `consensus.rs`). An operator changes them
through any node (`icecore-node tenant`, `key`, `class`, `tenants`; `Control::Tenant`), with no
file edited and no node restarted.

- **A log of commands**, replicated by Raft (`openraft`, chosen in `private:results/control.md`) over
  the peers' own connections (`Kind::Raft`, a peer's alone). A command is answered once a
  majority holds it on disk and the leader has applied it; a command the state refuses is
  committed too and changes nothing. The log and the votes are files of checked records under
  `<data_dir>/control`, synced before a node answers for them.
- **Its timing is the config's:** `control_heartbeat_ms` (250 ms by default) and
  `control_election_ms` (`[1000, 2000]`), each election timeout drawn from that range and
  above the heartbeat, or the node does not start. A dead leader is replaced in two to three
  times the range's end (2 to 6 s by default). A vote is synced by the candidate and each voter
  before it counts, so the range's start must be above what a sync of `<data_dir>/control`
  takes under load: with the library's 250 to 500 ms, a loaded disk let no election end
  (`consensus::model::a_leader_is_elected_while_every_commit_is_slower_than_the_election_timeout`).
- **A tenant's streams are those under `<id>/`.** The service names the prefix, and ids hold
  no `/`, so no tenant's prefix reaches another's.
- **Deleting a tenant** stops its keys and drops its class. Its streams stay as they are,
  with no class any more (nothing trims them): `icecore-node streams --prefix <id>/` names
  them, and whoever deleted the tenant deletes each as any stream is deleted
  (`Control::Delete`, with the cluster's token). So the id is kept as deleted and is no
  tenant's again: a tenant created under it would read what the other left.
- **A key is `pk_<tenant>_<key>_<secret>`**, printed once when it is issued. The state holds
  the SHA-256 of the secret. A key's id is issued once in a tenant's life: a revoked key stays
  revoked though the command that issued it arrives again. The same key issued again, while
  it is good, is issued and changes nothing: the command line asks the next node when one
  gives no answer, and the secret it prints is the key's either way. A command refused after
  a node gave no answer may be the first try's own doing ("no such key" for a revocation that
  took), and the command line says so.
- **Every node answers for a key from its own copy**, at the hello and again at every request,
  so a revoked key stops on connections that are open. A live feed is a request for as long
  as its connection lives: the node it was opened on (one of the stream's, or one that carries
  the feed of one of them) asks again before it reads what it will push, and every quarter of
  a lease while there is nothing to push, and ends the feed with the refusal
  (`Node::feed_goes_on`; what it had read before may still arrive). A node takes keys only while it has
  confirmed its copy with the leader within the lease (`LEASE_MS`, 10 s; it asks every quarter
  of it), counted from when it asked (`KeyLease` (`private:crates/models/src/control.rs`)): no node takes a key a
  lease after its revocation was committed, and a node cut off from the others takes none
  after a lease. Tokens of the config file are untouched by any of this: they are compared
  first, so one shaped like a key (`pk_prod_ingest_8f3a`) is the token it was, and a node
  with `control: false` takes no key.

- **Both doors of the gateway take a key** beside the tokens of their config, which go on as
  they were (`gateway::Keys`). A token shaped as a key that is none of the config's is asked
  of the nodes (`Control::Scope`, for the cluster's own token and peers only: a node tells
  what a key opens to no tenant). The nodes are asked in turn: one that takes the key is
  believed, one that does not may be cut off and the next is asked, one that is down is
  passed over. The gateway goes by the answer for `KEY_TTL` (1 s) and asks again at the next
  request after that, on a connection that stays open too; a feed and an HTTP tail ask as
  they go. It keeps the answers of 10,000 keys, each under a digest of the token. A key's
  tenant is confined to `<tenant>/` as a config's token is to its prefixes, counted and
  metered to that prefix's ledger (`GET /v1/usage` answers for it), and held to its class's
  `append_bytes_per_s` across the cluster (Fair shares).
- **A tenant's quota** is its class's `stored_bytes` (`icecore-node class --stored-bytes`):
  the bytes its streams hold on the nodes' disks, every copy counted (a tenant on three
  copies stores three times its events, and is billed so). A gateway sums what each node
  says the tenant's prefix holds (`Control::Stored`), goes by the sum for 10 s
  (`Keys::quota_ttl`), and takes no append from a tenant at its quota: 507 with the two
  numbers at the HTTP door, `Rejected` over frames. Reads and deletes go on, and a delete
  frees the quota at the next sum. A tenant passes its quota by at most what it appends in
  those 10 s (its rate bounds that); nodes that do not answer count nothing, so a tenant is
  never refused on no evidence, and if none answers the last sum stands. When the sum is 10 s
  old one request asks again and the others go by it meanwhile. The quota is checked before
  the batch is looked at: a retry of a batch the nodes already hold is refused like a new
  one (`Rejected` over frames, which a producer otherwise reads as a conflict), so a producer
  at its quota cannot learn that its last batch was stored until the tenant deletes. A
  config's token has no quota.
- **A tenant's quota of streams** is its class's `streams` (`icecore-node class --streams`):
  a gateway takes no append that would start a stream past it (507, "holds n of q streams",
  at the HTTP door; `Rejected` over frames), and appends to the streams it holds go on. The
  gateway lists the tenant's streams from the nodes (`Control::Streams`) every 10 s
  (`Keys::quota_ttl`) and counts a stream it lets start from then; a tenant passes its quota
  by at most the streams it starts through other gateways in those 10 s. A delete frees a
  stream's place at the next list. With no list (the nodes cannot give one), the last stands,
  and with none nothing is refused. A quota of streams is format 6 of the control plane's
  snapshot (`control::VERSION`), which a release before it refuses.
- **A class changed after a key is issued** (a quota or rate tightened) reaches a gateway
  within `LEASE_MS + KEY_TTL` (11 s), as a revocation does (below): the gateway goes by a
  node's answer about the key, scope and class together, for a second, and a node answers
  from a copy confirmed within the lease.
- **A revoked key stops at a gateway within `LEASE_MS + KEY_TTL`** (11 s) of the revocation
  being committed: no node says it is good a lease after, and the gateway goes by a node's
  yes for a second (`KeyLease`, `GwBounded`). A node whose copy is not confirmed
  within the lease answers that it cannot say, which is not that there is no such key
  (`Plane::said`). With no node that can say (none in reach, or the ones in reach cut off
  from the control plane's leader), a key opens nothing and its holder is told that it could
  not be checked (503 at the HTTP door, an error to a hello and to a request, `Unknown` to
  an append, which the SDK sends again), not that it is bad (401, the connection ended at
  its hello, `Rejected`). An HTTP tail of a quiet stream may stay open, sending nothing but its keep-alive, a
  keep-alive (15 s) longer.

Limits: the voters are the config's peers, for good (a node added needs a membership change,
not built).

**A node that lost its `control/` directory rejoins as a learner** (a disk replaced, a data
directory emptied; `WipedVoter` (`private:crates/models/src/control.rs`)). A node that opens an empty `control/` is
gated before it takes anything in: it neither votes nor stands, and asks every other node for
its vote and how far its log goes (`Consensus::settle`). If none of them ever heard from a
leader (no entry past its log's first, no committed vote), the cluster starts
for the first time and the node initializes the log; this needs every node up once. If one
did, and half the cluster (itself not counted) answered, its directory was lost: it takes entries only
from a leader no older than the newest vote among the answers (it forgot its own), logs "the
control plane's directory is empty and the cluster has a log: rejoining as a learner", and
asks the leader to rejoin it. The leader makes it a learner (`change_membership`,
`add_learner`), waits until it holds the log, promotes it, and answers; the node logs
"rejoined the control plane as a voter" and votes again. A leader that changes on the way does
it all again, and so does a node stopped on the way (`meta["rejoin"]` in `state.redb`).
While it is a learner, the other voters must all be up to commit (two of a cluster of three).

During a cluster's first start, a node whose probe round ends after the others have formed
(a slow start, a late network) is taken for a lost directory, as it must be (the two look the
same), and rejoins the same way. Until a leader clears and promotes it, a few tens of
milliseconds (median 15 ms from its decision, at most 221 ms of five nodes, measured in
process; spec/README.md), the cluster tolerates one failure fewer: lose the leader then, with a majority gated, and no leader is
elected until it comes back or an operator steps in.

Two directories lost at once, before the first is back: a node that is itself rejoining
answers with a vote it does not remember, so its answer gives no floor and counts for no half
(`consensus::told`). Of five, each finds half the cluster among the three others and
rejoins. Of three, each has one such answer, the other's, and waits for good: safe, but the
control plane is down until an operator restores one of the two directories (or the third
node's, copied while it is stopped).

Other limits. The state is at most 12 MiB as a snapshot (`control::MAX_STATE_BYTES`: at least
25,000 tenants of one key each, about twice that as ids and numbers come): a node far behind
is sent it in one message, a frame, so a command that would grow it further is refused ("the
state is full") until a tenant is deleted; sending it in parts is not built. Key digests are compared for every key of the tenant at each request (64 at most).
A tenant's class (`class`) is
applied by every node from its copy, as a class `<tenant>/*` of the config file would be (its
age limit and its other rules; `Node::class`); its rate is held by each gateway on its own
(two gateways give a tenant twice its rate), and not by a node that a key reaches directly. A
gateway asks the nodes about every string shaped as a key that is presented to it, at most
once a second a string, with one question in flight for a key (its other requests wait for
that answer) and 256 over all keys (`gateway::Asked`: keys that share one of the 256 gates wait
for each other's questions, each as long as the nodes take to answer). A node
that has confirmed no copy since it started does not know the classes: until it has (a moment
with a leader in reach; for as long as there is none), it answers "ask again" to a client's
append or read of a stream that may be a tenant's (`<id>/...` with no class in the config
file) and trims nothing of it, where taking it for a stream with no class would store what a
class refuses and serve what an age limit has ended (`Node::class_unknown`). A peer's
repair is answered meanwhile (it trims by no class the node has not learnt), so the copies of
such a stream are completed with no leader in reach. Unlike a
key, a class does not lapse with the lease: a node cut off keeps the last class it learnt, as
it keeps a class of its config file. A class changed meanwhile (an age limit raised is the
one that matters: the node still trims by the shorter) takes effect there when the node is
back; refusing a tenant's appends on every node that lost the leader would be the outage. Clocks: a node counts its lease on its own monotonic
clock, from its own question, so a wall clock that is stepped and the difference between two
nodes' clocks do not move the bound; what does is that clock's drift over one lease, and a
machine suspended and thawed (the clock stands still: it takes keys for the rest of its lease).
A key's expiry (`expires_ms`) is a date, by each node's wall clock.

## The audit log: what was done to a tenant, in its own stream

Off until configured (`audit: true`, with `control: true`, on every node). Each command of
the control plane about a tenant (`create_tenant`, `issue_key`, `revoke_key`, `set_class`
(its retention and other rules, rate and quota), `delete_tenant`) and each delete of one of its
streams (`stream_deleted`) is recorded once in the stream `<tenant>/_audit`, in the order the
cluster took them. The tenant reads it with its keys like any of its streams. Nobody writes or
deletes it but the cluster: an append to it from a client, a scoped token, a key or the
unscoped token is rejected, a delete is `forbidden`. A record is one event, JSON: the command
as it was sent (a key's digest left out) and `at_ms`, the time the node that took it was asked
(its wall clock), which is also the event's time:

    {"op":"revoke_key","tenant":"acme","key":"k1","at_ms":1764150000000}

How (Audit (private:crates/models/src/control.rs), every rule switched off once by a config that must fail):

- **Outbox.** The node sends the command as `Logged { at_ms, command }`. Applying it applies
  the command and, if it applied, adds a record to the replicated state (`State::pending`), so
  a committed action has its record on a majority of disks, whoever then crashes; a command
  that is refused, or never committed, has none.
- **Same.** The record's sequence is the tenant's count of records when it was applied. Its
  batch is a function of the record alone (`control::audit_batch`: writer `audit`, the last
  epoch but one), so the batch identity makes every copy of it one: a record sent again is a
  duplicate. The epoch is above the delete floor a client's `<tenant>/_audit` left, written
  and deleted while the audit log was off (unless that client used one of the last two).
- **AckFirst.** The control plane's leader appends each pending record (`Node::drain_audit`,
  every 250 ms) and, once the append is acknowledged on two nodes, commits `Drained`, which
  takes it out of the state. A leader that crashes between the two, or is deposed, leaves it
  pending; the next leader sends the same batch again.
- **Skip.** Each tenant's records go in order, and one that cannot be stored now (its
  stream's nodes are down) holds up that tenant's alone until the next pass. One the store
  refuses for good (another batch under its identity, written before the audit log was on;
  a floor above it) is dropped: counted in `icecore_audit_dropped_total`, logged as an error,
  and drained, never retried in front of the others. The first version went in order over
  every tenant and stopped at such a record, so all records waited behind it
  (`MC_audit_wedged`).
- A delete is recorded before it is done: one that then fails is recorded as asked, and its
  retry again. Every delete of a name shaped as a tenant's (`<id>/...`) is sent to the log,
  which says whether the tenant exists: the node's copy, confirmed every few seconds, may not
  hold a tenant created just before (a delete sent then went unrecorded), and a delete of no
  tenant's stream is done with no record.
- At most 1,000 records of a tenant are pending (`control::MAX_PENDING`). Past it the leader
  cannot reach that tenant's audit stream's nodes, and the tenant's recorded commands are
  refused ("the audit log is behind") rather than taken without their record; other tenants'
  go on, and so do commands that are not recorded (a drain). The audit record is appended at
  as many copies as the stream's placement holds (one, for a tenant kept on one copy), and
  only a conflict (other bytes under its identity, a floor or retention past it) drops it; a
  rejected append waits.
  `icecore_audit_pending` says how many wait.
- The audit stream is kept by its tenant's class (its age limit), as plain events, never
  packed.

What it does not see. Operators' access to production as far as a node sees it is the
control-plane commands and deletes above: the node cannot tell an operator's unscoped token
from a gateway's, which carries every tenant's reads and appends, so neither's reads or
appends are recorded. Naming operators (a token each, recorded by name) and recording their
reads is not built. A client cannot send `Logged`, `Drained` or `StreamDeleted` itself (`not a
command about a tenant`). Upgrading: turn `audit` on only once every node runs a release that
has it (an older node does not know the new commands, and stops applying the log). The
control plane's snapshot formats are cumulative (a reader of one reads every one before it)
and a state is written in the lowest that holds it: 2 with neither a list nor anything of the
audit log, byte for byte as before both; 3 with a list alone (`Command::Replace`); 4 once it
holds an audit record or a tenant's count of them. A node of a release before 4 refuses a
format-4 snapshot loudly, and does not misread it.

Not built: a deleted tenant's `_audit` stream is kept for good (its id is never reused, and
nobody may delete it while the audit log is on); a static class of the config file that
matches `<tenant>/_audit` is the stream's class, with the rules it says; the Audit model lets
any node drain, the code drains on the leader (a narrower case of the same steps).

## Metrics and positions that do not grow with the sessions

With a stream per session, anything kept or exported per stream grows for as long as the node
runs. Three things did: a metric series per reader group and stream, a reader's position per
group and stream, and nothing said who wrote how much.

**Readers, per class** (`Node::metrics`). A position on a class's stream is counted under the
class: `icecore_class_positions{stream="acme/*"}` and `icecore_class_lag_events{stream="acme/*"}`,
one series each however many streams and groups the class has. The lag is that of the class's
streams in RAM: a scrape loads no stream from disk, and an idle stream's readers are either
caught up or will show when it is next written or read. A stream the config names keeps
`icecore_group_lag_events{group,stream}` and `icecore_group_commit_age_seconds`, as
a Kafka deployment's alerts expect, and so does a stream no config covers: a deployment with
sessions gives them a class (`"*"` covers every stream).

**Traffic, per token.** `icecore_token_{appends,append_bytes,requests,sent_bytes,refused}_total`,
labelled with the token's prefixes (`token="acme/"`; the unscoped token is `token="*"`), never
the token: it is a secret, and `/metrics` is not behind one. Tokens with the same prefixes count
together, as two tokens of one tenant do during a rotation. `append_bytes` counts acknowledged
appends' batches as sent; `sent_bytes` what reads and live feeds returned. A peer's requests
are the cluster's own and are counted under no token. These are per node: a tenant's total is
the sum over nodes.

**What retention and deletes did.** `icecore_retention_trimmed_batches_total{stream}` counts the
batches a stream's own retention forgot, under its config key (its name, or its class), and
`icecore_stream_deletes_total` the deletes this node accepted that deleted something.

**A position expires with its stream's age limit** (`Node::expire_positions`, every retention
pass). A position older than the limit points at nothing the stream still holds, since
everything at or before it has expired, so a reader that comes back with it reads what a reader
without a position reads. The position is dropped from RAM and from the next snapshot; each
node does so by the commit's own time, so they agree without a record. A restart may replay an
expired position from the log, and the next pass drops it again. Kept: positions on streams
without an age limit, and positions from a snapshot of the format before commit times.

Limits.
- A scrape still visits every position the node holds (a prefix match each); the series are
  bounded, the work is by positions (`Limitation:` in the code).
- A stream no class covers and no config names keeps a series per group, and its positions do
  not expire.
- The counters are since the node started, per node. A cluster-wide total, and a bill, are the
  gateway's (plan item C4).

Tests: `node::props_metrics` (the series of a scrape against the rule spelled out, as a
property; position expiry against a reference through restarts; a scrape that loads no stream;
each token's counters; trims and deletes) and `features/metrics.feature` (real node processes:
as many series at 25 sessions as at 5, a tenant's traffic under its prefix on each node, a
position gone from every node after its stream's age limit and after a restart).

## Fair shares: an append rate per token

One log and one group commit per node means one tenant's burst is every tenant's latency
(`private:results/session-log.md`, "Neighbours"). A token may carry `append_bytes_per_s`.

**The limit** (`Limiter`, in `Node::handle` before anything is stored) is the generic cell rate
algorithm: one number per token, the time at which the bytes it has been admitted are paid for
at its rate. An append goes ahead at that time and adds its own bytes' time to it. Time the
token did not use counts as credit, up to one second's worth (`LIMIT_BURST_NS`), so a token
within its rate never waits, however it cuts its bytes into batches.

**Over its rate, an append waits** for its turn: its ack is later, which is what slows a writer
that sends one batch after another. An append that would wait longer than half a second
(`LIMIT_MAX_WAIT_NS`, under a client's RPC timeout) is refused before any side effect and
charged nothing, with the answer a client already retries (`Unknown`, no copy): the SDK's and
the mesh client's retry loops need no change. What a token can have waiting on a node is so
bounded by half a second of its rate.

**It shows** in `/metrics`: `icecore_token_rate_wait_microseconds_total` and
`icecore_token_over_rate_total`, under the token's prefixes.

Limits.
- **One counter for the cluster** (`Node::admit_rate`, modelled in
  `private:crates/models/src/rate.rs`). A rate's counter is one node's: the first that answers of the
  cluster's list, sorted by id and turned by a digest of the token (a key's tenant: its
  prefix). The node an append reaches asks that one (`Control::Admit`, the cluster's and the
  peers' tokens only), which counts it and asks no other; so do the gateways, for their
  tokens and keys (`gateway::Keys::admit`). A tenant through any number of gateways and
  nodes gets its one rate. The tolerance: each fault (the counting node down, or back)
  starts a new counter, which grants one more burst (a second of the rate); a node that is
  up but does not answer in time, a partition, or nodes on different lists while a list
  changes, split the count among as many counters, each at the rate, until they agree again
  (within an RPC timeout of the node answering, or a list's round). A rate that changes
  keeps what was counted. Cost: one RPC to the counting node for each rate-limited append
  that does not reach it first, and while that node does not answer, its RPC timeout on
  each. A gateway that no node answers (every node down, or none of a version with
  `Control::Admit`: upgrade the nodes before the gateways) counts alone, as before.
- **A rate bounds bytes, not what one batch costs the others.** A single large batch still
  holds the node's group commit while it is written; `private:results/session-log.md` has what a rate
  buys beside 1 MiB and 4 MiB events. Smaller batches (plan item A4 splits large events) are
  what bounds that.
- Reads and live feeds are not limited, nor is the unscoped token or a peer.
- Rates are static config, as tokens are.

Tests: `node::model_limiter` (properties: what is admitted keeps to the rate plus one burst over
every stretch, a refusal charges nothing, a writer at its rate never waits; on a node, a token
over its rate waits, then is refused and stores nothing, while a token without a rate is held by
none) and `features/limits.feature` (real node processes: a tenant slowed, refused and retried
without losing an append; a writer without a limit beside it).

## TLS

Tokens and every event cross the network between clients and nodes and between nodes. With
`tls` in a node's config (`cert`, `key`, `ca`: PEM files) the node's listener accepts only TLS
and the node dials its peers with it; addresses say so (`tls://host:port`), in `peers` and in
what a client is given. It is rustls with the ring provider (`transport.rs`).

- **Who is checked.** The dialing side checks the server's certificate against the CAs it
  trusts (`transport::trust`: a node's `tls.ca`; a client's `trust_ca`, or `ca` in the CLI's
  `cluster.json`) and against the host in the address. Clients and peers are still known by
  their token, not by a certificate: TLS keeps the token and the events from the network, the
  token says who is asking.
- **All or nothing on a node.** A node with `tls` refuses to open with a `tcp://` peer, and one
  without it with a `tls://` peer: a mix would send the peers' token in the clear one way. A
  client that does not speak TLS gets no answer (the handshake fails and the connection
  closes); one that never finishes its handshake is dropped after 5 s.
- **A certificate is replaced without a restart.** Each handshake looks at the two files'
  modification times and loads the pair again when either changed (`Reloading`). A pair that
  does not load, or whose key is not the certificate's (one file replaced, the other not yet),
  leaves the pair it has serving, and says so in the log. Replace each file with a rename.

Limits.
- **Not a rolling change.** Turning TLS on changes every address in the cluster at once, as
  adopting `peer_token` does ("Upgrading and rolling back").
- **One set of trusted CAs a process** (`Limitation:` in the code). A node's own `tls.ca`, and a
  client's, are read once: a new CA takes a restart (a new certificate under the same CA does
  not).
- **No client certificates**, and `/metrics` stays plain HTTP on its own port.
- **The Go client dials `tcp://` only** until plan item C3.

Tests: `transport::props` (an address keeps its scheme, host and port, and nothing else
parses), `props_tls` in `tests/cluster.rs` (3 nodes over TLS replicate to each other and serve
a client that trusts the CA; a plain client, another CA and another name get nothing; a
certificate replaced on disk is served, half a pair or a damaged one is not; configs that
cannot hold are refused at the open) and `features/tls.feature` (real node processes:
replication, repair and a restart over TLS, a plain client refused, a certificate replaced
under a running cluster).

## Events larger than a batch

A batch is at most 8 MiB (`MAX_BATCH_BYTES` in `proto.rs`), and one that size holds the node's
group commit for tens of milliseconds while it is written. The broker's cap stays; the SDK cuts
large events instead (`clients/rust`, `Producer::set_chunked`, `Consumer::set_chunked`).

**A batch must fit a segment.** A batch is one record, and a record does not span segments:
a node refuses, before any side effect, a batch whose record (with the longer key of a
replacement) is larger than its `segment_size` less the 4 KiB header (`Wal::fits`), from a
client and from a peer, with `Rejected`, unless the node holds that batch already (stored
when `segment_size` was larger: a byte-identical retry is a duplicate). Size segments above 8 MiB and 8 KiB when clients may
send the largest batches (the default is 1 GiB). Before this the node queued such a batch and
the log refused it: the client was told `Unknown` and retried every node until its deadline,
the node that had claimed its dedup ids fenced itself and exited, and a peer that had
recorded those ids dropped the event from the client's retry as a duplicate and acknowledged
an empty batch (`features/oversize.feature`, which failed on the release before: the 1.1 MB
event was acknowledged on two nodes that held 54 bytes of it).

- **On the wire and on disk, a large event is several events** of its writer log, in sequence,
  each at most 512 KiB (`CHUNK_BYTES`) with a one-byte tag in front: whole, first, middle or
  last chunk. The broker stores, replicates, repairs and trims them as any events. A chunked
  producer sends what it has buffered as batches of about 1 MiB, up to 128 (8 MiB) in flight.
- **A chunked consumer yields an event only whole**, with its first chunk's sequence and time.
  Chunks whose first it did not see are passed over (it started inside the event, or retention
  cut it), and an event with a chunk missing is dropped (a producer that died between two
  chunks never ends its event). It never joins the head of one event to the tail of another:
  chunks of one event have consecutive sequence numbers.
- **Its position is at an event's start.** `cursor` and `commit` give no later than the first
  chunk of an event not yet yielded, so a consumer that resumes reads that event from its
  start, and none twice.
- **Dedup.** The event's dedup id goes on its first chunk only; the others have none, so the
  broker does not take them for copies of the first. An event sent twice loses its second first
  chunk at the broker, and the consumer passes over the rest.
- **Bounds.** A consumer holds one event per writer log in memory while it is being put
  together, at most 256 MiB (`MAX_EVENT_BYTES`); a larger one is passed over and reported as an
  error by the next `poll`, as is an event without a tag (the stream is not chunked).

Limits.
- **Opt-in, per stream, at both ends.** A consumer that is not chunked sees the tagged chunks
  as events; a chunked consumer on a stream that is not refuses its events. Nothing on the
  broker says which streams are chunked.
- **An event is not atomic on the broker**: its chunks are acknowledged batch by batch, and a
  reader sees it only when its last chunk is durable. Retention by bytes counts chunks.
- **Not for compacted streams** (a `put` is tagged and never cut: the newest value of a key
  is one event), and not in the Go client.
- The bytes of a 64 MiB event are in the producer's memory twice while it is sent (the
  caller's and the buffered chunks), and once in the consumer's.

Tests: `icecore-client`'s `props` (any events round-trip in chunks of any size; a reader from
anywhere yields whole events and resumes at an event's start; whatever chunks are missing, it
yields only events that were sent; the bound), `model` (a 3-node cluster with a node down or
not: events of up to 3.5 MiB whole, once and in order, a duplicate dropped, a reader that
commits and resumes, a reader that is not chunked) and `features/large.feature` (real node
processes: a 64 MiB event through a node's restart).

## A stream's nodes: more nodes than copies

A cluster grows past three nodes for room, which it only gains if a stream is stored on some of
the nodes and not on all. A stream is on `target_copies` nodes (3), or as many as its config's
`copies` names (`streams: {"scratch/*": {"copies": 2}}`), whatever the cluster's size
(`placement::nodes_of`, `Node::holds`; Placement (private:crates/models/src/mesh_b.rs)).

- **Which nodes: a hash of the stream's name and each node's id** (rendezvous hashing: the
  heaviest nodes take the stream), one node per failure domain, as an ack counts copies. Every
  node computes it from its own config, so nothing is stored or agreed on per stream, and a
  node added to the list takes a share of the streams without moving any between the others.
  In a cluster of no more nodes than copies, each in its own failure domain, every node holds
  every stream, as before.
- **Only a stream's nodes store it.** One of them accepts an append, takes its own copy and
  hands the batch to the others; the ack's copies are among them. A node asked to replicate a
  batch of a stream it does not hold refuses, and repair fetches only the logs of the streams
  a node holds.
- **Any node still answers for any stream.** A node that does not hold the stream passes the
  request to one that does, the first in the stream's order that answers, and returns its
  answer: appends, reads by cursor or by time, the end of a stream, a compacted stream's
  values, a delete, and a live feed of the stream (carried over a connection of its own, and
  ended when the client goes). A request that a peer passed on is never passed on again. An
  append through such a node costs one more hop; `icecore_forwarded_total` counts them.
- **The nodes' own streams are on every node** (`__positions`, `__floors`): a reader's
  position is committed on any node, durable on a majority of the copies it makes at once and
  taken to the rest by repair (a read of it on another node a moment later may be the one
  before); a delete's record reaches every node, so a node that takes a stream later (a
  changed list) already knows what was deleted.
- **A delete asks the stream's nodes** for its writers, and returns once each of them that is
  up has applied it. A conflict under one identity is settled by a majority of the stream's
  nodes.

Limits.
- **Nodes that go by their configs need the same list of nodes, `target_copies` and `copies`
  of every class**, and nothing checks the configs against each other. Nodes that disagree
  store a stream in different places: a node refuses what its own list does not give it, so
  nothing is lost, and appends through the disagreeing nodes are not acknowledged. A request
  a peer passes to a node that, by its own list, does not hold the stream is answered with an
  error, not as if the stream were empty (except where the stream ends, which a delete asks
  of every node on its own account). A list given by `icecore-node place` says how many nodes
  a stream is on, so nodes that go by one list agree ("Changing the list of nodes", below);
  the command stops if the configs it would take that from differ.
- **The stream's first node that answers is the one a request passed on gets**, as a client
  that asked that node itself would: one that came back empty and is still repairing answers
  with what it has so far. An append whose outcome that node cannot say goes on to the
  stream's next node. A node that does not answer costs the requests passed to it one RPC
  timeout, then is left alone for a moment.
- **Upgrading a cluster of more nodes than `target_copies`**: a node of the version before
  still stores what a client hands it and copies it to peers of its own choosing, and the
  upgraded nodes that are not the stream's refuse those copies. Until every node is upgraded,
  an append through an old node may not be acknowledged, and one acknowledged on two old
  nodes is read only once one of the stream's nodes has fetched it in repair. Upgrade every
  node before relying on reads through any node.
- **A class of one copy** (`copies: 1`) takes appends that ask for one copy. The SDK's
  producer asks for two; such a class is for writers that set their own.
- **The list changes only by `icecore-node place`** ("Changing the list of nodes", below), or
  by the control plane's leader with `replace_after_ms` ("Replacing a node that stays
  unreachable"). A
  node whose config alone names more nodes than its peers' do takes its share of new appends
  and nothing the streams' other nodes hold.
- **`target_copies` changed its meaning** for a cluster of more than `target_copies` nodes:
  it was the copies an append made at once while repair took every batch to every node, and
  is now the nodes that hold a stream. On an upgrade of such a cluster, the nodes that are no
  longer a stream's keep what they have of it until retention turns their logs over.
- **There is no feed of every stream.** A feed names its streams (`Kind::Subscribe`: one,
  from a cursor; `Kind::SubscribeMany`: a set, from now), and a request that names none is
  refused (`PEER_PROTOCOL` 6): of every stream it was every tenant's, with no position to
  resume from.
- **A client asks where a stream is** (`Control::Nodes`, to any token that reads or writes
  the stream; `MeshClient::nodes_of`), and sends to its nodes itself. The SDK's producer
  sends to the stream's first node, so the append is taken there and a stream's producers
  still meet one dedup index; it asks again when another node took an append. Its consumer
  reads from the stream's nodes only, and asks again every 10 seconds or after an error.
  `Client::end` asks the stream's nodes and counts their answers: two answers through nodes
  that pass the question on can be one node's end. A stream's first request costs one more
  round trip; a request to any other node is still passed on, as before. Nodes of a version
  that does not say where a stream is: producers and consumers work as before, and
  `Client::end` is an error. Upgrade nodes before clients. The Go client's consumer reads
  from the stream's nodes as the Rust one does (a node it was not given is left out); its
  producer still sends to the node a hash of the name gives it.
- One node of a failure domain holds a stream. A cluster whose nodes share domains has fewer
  holders per stream than `copies`, as it had fewer copies per ack.

Tests: `placement::props` (one node per domain whatever the list's order; a node added moves
no stream between the others; the spread over five nodes; the answers this version gives, which
every version must), `props_placement` in `private:crates/cluster/tests/cluster.rs` (five nodes: a stream
on its three and served through all five, with one of its nodes down and after it returns, a
class's own copies, a replicate and a peer's append refused by a node that does not hold the
stream, a delete and a tenant's commit through such a node, a feed carried and ended with its
client or its node, none of a stream's nodes up, and a model test of appends and repairs
against `Placement`'s invariants) and `features/placement.feature` (real node processes).
<!-- agents -->
## The gateway: the tenants' door

Tenants do not connect to nodes. They connect to a gateway (`icecore-gateway --config` with `listen_tcp`,
`crates/gateway/src/frames.rs`; the design notes, D2), which speaks the nodes' own frames:
`private:results/protocol.md` measured them the fastest of eight candidates, and the SDK works through
a gateway unchanged. A gateway holds no stream and nothing a restart loses; any number of
them stand in front of one cluster.

- **Who.** A connection's hello names a tenant by its token (`tokens` in the gateway's
  config, the node's `TokenConfig`). Every tenant's token is compared, each to its end. The
  token the gateway is to the nodes (`node_token`) is no tenant's, and a tenant's token is
  unknown to the nodes: a tenant that finds a node's address gets nothing from it.
- **What.** The node's one rule (`node::need`, `TokenConfig::allows`): a request about a
  stream under one of the tenant's prefixes, to read or write as its token may. Refused at
  the gateway, before any node sees them: another tenant's stream, a request that is not
  about one stream (status, repair, placement), a feed without a stream and a cursor, a node's own list,
  and anything a node says to a node (a replicate).
- **An append keeps its bytes**, so its identity holds through the gateway: the node's ack
  goes back as it is, with the copies and the nodes that hold them. An append no node could
  acknowledge is answered `Unknown`; the SDK sends the same bytes again, through this
  gateway or another, and the nodes store them once. One refused for its stream is
  `Rejected` before any side effect.
- **Where.** Every gateway sends a stream's requests to the same node first (a hash of the
  stream's name), then to the next: a stream's appends meet one node's dedup index, until one
  fails over, when the next node's index decides (best effort: the log may then hold an id
  twice, and the SDK's consumers deliver it once within the window, which goes by when the
  nodes took each batch: a read asks for times, `Kind::TimedBatches`). That node passes
  the request on if it does not hold the stream. A tenant that asks where a stream is is told "here", with its
  nodes' dedup window, which its consumers keep the ids they delivered for.
- **How much.** A tenant's `append_bytes_per_s` is one rate for the cluster, counted by one
  node whichever gateway its appends come by (Fair shares, above).
  Requests in flight are held to `inflight_bytes`, a connection's answers to
  `CONN_OUT_BYTES`, its feeds to `MAX_FEEDS_PER_CONN`, as on a node.
- **Feeds.** A tenant's live feed is a node's, frame for frame, over a connection of its own
  from the gateway, which ends the node's feed when the tenant's ends.

Limits.
- **Tenants are static config**, read when the gateway starts, as a node's tokens are: a key
  issued or revoked is a restart of every gateway until the control plane (plan stage 9).
- **A rate is per gateway**: with two gateways a tenant gets twice its rate (stage 10).
- **A stream's name is the tenant's prefix and the rest**: the gateway does not put the
  prefix on for the tenant.
- **One hop more when the first node does not hold the stream** (two in five on five
  nodes). Limitation: the gateway could ask where a stream is, as the SDK does, and keep it.
- **A connection to a node per feed.** Limitation: a frame that ends one feed, and feeds
  sharing a connection, when tenants park many tails.
- **The gateway does not parse a batch** beyond its stream's name: the node checks it, as
  it checks any client's. A request reaches one node at a time, never a peer's path.
- **No HTTP and no QUIC yet**: the binary frames over TCP or TLS only (the rest of stage 4).
- **`/metrics` of its own**: none yet. `Gateway::counts` holds a tenant's appends, bytes,
  requests, refusals and appends over its rate, for the usage ledger (stage 8).

Tests: `frames::props` (a config that would not confine a tenant is refused; a hello is a
tenant exactly when it carries that tenant's token; a stream's first node), `props_gateway`
in `private:crates/cluster/tests/gateway_frames.rs` (three nodes behind a gateway: appends acknowledged on two
nodes and read back from each, a retry through a second gateway stored once, lists,
positions, tails and deletes; every request outside the prefix, about no stream or of a
node refused, by a token that reads and writes and one that only reads; a tenant over its
rate; a node down, and none up; the SDK with context extents end to end) and
`features/gateway.feature` (real processes: a node stopped, the gateway killed and
restarted).

## The HTTP door: the codec at the server

The service's gateway (`icecore-gateway`, `crates/gateway`) opens two doors from one config:
the frames door above (`listen_tcp`) for the SDK, and an HTTP door (`listen_http`) for a
client with no SDK: `curl`, a script. (Not a browser's page as it is: the token is read
from `Authorization: Bearer` alone, which `EventSource` cannot set, and the door answers no
CORS preflight.) Such a client has no codec, so it sends each
request of its session whole; the gateway stores what the request adds and gives events back
whole (`crates/gateway/src/http.rs`).

| Request | Does |
|---|---|
| `POST /v1/streams/{stream}/events` | Appends the body as one event; answers once it is on two nodes, with the event's writer, epoch and sequence. With `Content-Type: application/x-icecore-extents` and an `Idempotency-Key`, the body is an event the client encoded (below). Under `<tenant>/agents/`, a raw event, with `Icecore-Dedup-Id` under that dedup id (below): names there are raw, so don't put encoded data there |
| `POST /v1/streams/{stream}/claim` | Takes the stream over as its owner, at a new epoch, on the client's behalf (below): `{epoch, next_seq}` |
| `GET /v1/streams/{stream}/events?cursor=&max_bytes=` | The events after a position, whole, and the position after them |
| `GET /v1/streams/{stream}/tail?cursor=` | The same as server-sent events, then each new event as it is stored |
| `GET`, `POST /v1/streams/{stream}/cursor?group=` | A reader group's committed position (`{cursor}`, `""` for none), and a commit of one (the body: a position) |
| `DELETE /v1/streams/{stream}` | Deletes the stream |
| `GET /v1/streams?prefix=&after=&limit=` | The names of the streams under a prefix that hold something |
| `GET /health` | 200, with no token |

- **The gateway is the session's writer.** A stream appended to over HTTP has one `Producer`
  in the gateway (`Http::writer`), context extents on, a writer log named after the gateway
  process. The stored bytes are what the SDK's own encoder would store: 50 requests of a
  growing conversation take under a tenth of their bytes (`tests/model.rs`). What the client
  does not get is the smaller upload: its requests cross the network whole.
- **Or the stream is raw**, as the Rust SDK's producers write it: the agent conventions'
  streams (`icecore_client::agent`; IDEAS an earlier change), every stream under
  `<tenant>/agents/` (an agent's mailbox, its replies, a session's input and output under
  `agents/sessions/`, a checkpoint store): don't put encoded data there. Its mode is its name's (`raw_stream`), so no append
  can change how a stream is read: the door writes such a stream with a plain writer and
  reads it as stored, an append with `Icecore-Dedup-Id: <id>` (percent-encoded) under that
  dedup id (stored once where the nodes keep dedup ids, `dedup_window_ms`, off by default);
  an encoded append there, an event whose bytes begin as an encoded event's, a claim of one,
  or a dedup id elsewhere, is refused (400), and an event over one raw
  record (`RAW_EVENT`, about 8 MiB) is 413. An event an older gateway wrote encoded there is
  refused to its readers (502), never given as garbled bytes. The TypeScript and
  Python SDKs' agents (`send`, `requester`, `mailbox`) are byte for byte the Rust SDK's, and
  read a mailbox from its group's position (`/cursor`, the one a Rust agent's `mailbox`
  reads; a commit names only writer logs the stream has, and counts against the tenant's
  rate as a claim does) (`private:crates/models/src/mailbox.rs`, `features/clients.feature`).
- **Or the client is the writer.** A client with the codec encodes each request itself
  (`extents::Encoder`, the SDK's) as its own writer log's, and posts the encoded bytes with
  `Content-Type: application/x-icecore-extents`, `Idempotency-Key: <writer>:<epoch>:<seq>`
  (the event's batch identity) and, if it likes, `Icecore-Time-Us`. The door checks the
  bytes with no chain (`extents::check`: the version, a root inside the log, one frame as
  the format has it, its length at most 256 MiB; nothing allocated;
  413 for one that rebuilds past the door's 64 MiB, as for one sent whole)
  and sends them as that batch, chunked as the SDK chunks them, a function of the request
  alone: a retry through any gateway, a restarted one too, is a duplicate, and answers as
  the first did. The answer's `next_seq` is the key of the log's next event. 409: the key
  was used for other bytes (or names a log of a deleted stream), nothing of this request is
  stored, and the event goes again in a new writer log from a reset. 503: the outcome is
  not known, and the same request again is safe. The door keeps nothing of these logs
  (`Door` (`private:crates/models/src/client.rs`)). Limitation: a producer a request, so the stream's first node is
  asked for each one; keep the answer per stream if the door's latency shows it.
- **Or the client owns the stream** (the design notes, F1-5). A
  claim (`POST .../claim`) takes the stream over at a new epoch through the Rust SDK's
  `Owner`, which the door runs against the nodes on the client's behalf and holds, one a
  stream, under that epoch (`Owners`: at most `open_streams` owners a tenant, past which its
  one used longest ago is put out and its epoch kept). A claim counts against the tenant's
  quotas and rate as an append of 64 KiB does. It answers
  `{"epoch", "next_seq"}`: every event below `next_seq` is acknowledged. An append with
  `Icecore-Owner-Epoch: <epoch>` is that owner's: the body is one event (as sent, or with
  `Content-Type: application/x-icecore-extents` one the client encoded, decoded at the door
  against the client's encoded events since its last reset, which starts at or after the
  claim's `next_seq` and after its last plain event (else 400); no `Idempotency-Key`). An
  owned stream holds its events raw, as every owner (the SDKs' too) stores them and every
  reader reads them, so encoding an owner's append saves bytes on the wire, not in storage. At the stream's
  next sequence number, acknowledged at a majority of its nodes, answered `{epoch, seq,
  next_seq}`. With `Icecore-Expect-Seq: <n>` it is stored only if `n` is the next sequence
  number. Refusals: 409 `fenced` (`epoch`: the newer owner's) when a newer claim, through
  this door or another, took the stream over; 409 `reclaim` when the door holds no owner of
  that epoch (it restarted, put the owner out, or is another door; the client claims again);
  409 `seq_mismatch` (`next_seq`); 404 `deleted` (`deleted_below`); 413 for an event over one
  owner's request (about 3.75 MiB); 503 when the outcome is not known (the client claims
  again: its next append, and any queued behind it, is `reclaim`; so is one after a client
  that went away mid-append). A door never appends under an epoch whose owner it does not hold:
  an owner rebuilt at the same epoch can lose acknowledged events (`MC_owned_resume`), so
  route each stream's requests to one gateway (sticky by stream name) and a reclaim follows
  only a restart or a change of routing. An owner reads its claim's log with
  `GET .../events?from=<seq>` and `Icecore-Owner-Epoch`, through the owner the door holds
  (`Owner::read`): `{events: [{seq, text | base64}], next_seq}`, the log as the owner holds it,
  earlier claims' events included, up to what is acknowledged, no superseded owner's (the plain
  read passes over an owner's events, which are not in the codec's form). Refused as an append
  is (a deleted stream 404 `deleted`), and only to a token that writes the stream: it holds
  the owner and names its claim. A gateway that does not hold the claim answers `reclaim`,
  never a stale read, so a journal reads only where it appends (route each stream to one
  gateway). The SDKs' journal (`journal(stream)`, `step(id, fn)`) is built on it.
- **Reads give events whole.** A read is a `Consumer` with the mode on, from the position the
  client gave. An event's body is `text` in the JSON when it is UTF-8 (a model request is:
  escaping costs a few percent where base64 costs a third), else `base64`.
- **A position is opaque and a page's.** A read answers with the position after the events
  it gave. A tail sends each read as one server-sent message whose `id` is that position, so
  a client that reconnects with `Last-Event-ID` gets the next message and none again. A
  tail with nothing to send waits on a feed from its position (above), and says so every 15
  seconds so that a dead connection is noticed.
- **The same tokens and the same rule** as the frames door (`TokenConfig::reads`, `writes`),
  from `Authorization: Bearer`. A status says which rule refused: 401 no tenant's token, 403
  outside its prefix or beyond what it may do, 404 not a request of this door (the nodes'
  own streams included), 400 a query or a position that does not decode, 413 an event over
  64 MiB, 429 over the tenant's rate, 503 the cluster did not store or answer.
- **Every refusal says a `code`.** Its body is `{"error": "<words>", "code": "<code>"}`: the
  words are for people and may change, the code is what a client branches on. By status:
  400 `bad_request`, 401 `unauthorized`, 403 `forbidden`, 404 `not_found`, 408 `timeout`,
  409 `conflict` (an `Idempotency-Key` that names other bytes), 411 `length_required`, 413
  `too_large`, 429 `rate_limited`, 502 `bad_gateway`, 503 `unavailable`, 507 `quota`.
  An owner's (the design notes, decision 1) have their own, where
  a status has several: 409 `fenced`, `reclaim` and `seq_mismatch`, 404 `deleted`
  (`http::code`). The SDKs' `IcecoreError` carries it as `code`.
- **What the door holds.** A writer per open session, each with its stream's arena (0.5 to
  0.9 MB measured for the SDK's, up to about 100 MiB for a session of large requests that
  share nothing): at most `open_streams` (10,000) and `writers_bytes` (1 GiB) of them
  together, past either of which the writer idle longest goes and its session's next
  request starts a new arena (it stores its context again); a writer idle for
  `writer_idle_ms` (5 minutes) lets go of its arena by itself. Requests in flight
  within `inflight_bytes`; at most 1,024 tails, 128 a tenant's token, each holding its
  stream's arena while it follows it, and for `tail_max_ms` (an hour) at most: then it ends
  whole and its client comes back with its last id (`Last-Event-ID`), so a held tail, read
  or not, gives its place back. A client that takes none of an answer's bytes for
  `write_timeout_ms` (30 s) once its buffers are full has its connection dropped, and gives
  back its place and its tail's (`icecore_node::stalled::Stalled`), whatever the HTTP route (the frames door
  has no such timeout). A reader whose own sink pauses that long is dropped too, by design.
  A client of an idle tail fills its buffers only with the 1 B/s keep-alives, so one that
  never reads is held for days: `tail_max_ms` bounds it, as it does one that reads.

Limits.
- **An append of a whole event over HTTP is stored at least once**, not exactly once: the
  client has no identity to retry under, so one whose answer was lost and who posts the
  event again stores it twice. The SDK's producer, and an encoded event with its key, are
  the exactly-once paths.
- **The door does not rebuild a client's event before it stores it.** `extents::check`
  sees the bytes alone: a frame that does not rebuild from its prefix, or whose checksum does
  not hold, is found by the log's readers, which pass over to its next root (the tenant's own
  log; no reader panics). Only a node that holds the chain can check that, and does not yet
  (plan row X4).
  The door itself sends an event a second time only when the cluster refused the first
  (`client::Refused`: a writer log closed for being idle, a stream deleted under its writer),
  by a new writer. An append with no answer within `append_deadline_ms` (30 s) is answered
  503 with its outcome unknown and is not sent again: it may be stored.
  Room for an append's body is taken from the door's `inflight_bytes` by its declared
  length, before the body is read: a body that has not come within `body_timeout_ms`
  (30 s) is answered 408 and its room is free again, and an append that finds no room for
  that long is answered 503.
- **One append at a time a stream** through a gateway, in the order they arrive. Through two
  gateways a stream has two writer logs, each with its own arena (it compresses less, and
  reads back whole).
- **A gateway that restarts starts each session's arena again**: the next request of an open
  session is stored whole once.
- **Every stream is read as an extents stream.** One written by an SDK that did not set the
  mode reads as an error here, until the broker knows a stream's class (plan stage 6).
- **A read from the middle of a session reads its arena first**, each request: a tail keeps
  it; a client that pages keeps nothing here. Limitation: readers kept by position between
  pages if paging through long sessions shows in a profile.
- **HTTP/1.1 only**, over TCP or TLS. HTTP is the door for clients with no SDK, not the fast
  path (`private:results/protocol.md`).
- **A stream whose name ends in `/events` or `/tail`** cannot be deleted through this door.

Tests: `http::props` (each refusal's status names its code, and a body keeps its words
beside it; any stream's path comes back as that stream and request, any path as a
nameable stream or none; a position's token round-trips and any other string is a position
of this stream or none; an event's body comes back from its JSON whatever its bytes; a
query), `model` in `private:crates/cluster/tests/gateway_model.rs` (three nodes behind both doors: a session
sent whole reads back whole in pages of any size, by a tail from the start and one that
reconnects, and by the SDK, with a node down or not; stored under a tenth; a session the SDK
encoded read over HTTP; every refusal and its status; lists, deletes and more sessions than
open writers; an encoded session retried through two gateways stored once) and
`features/http.feature` (real processes and `curl`: a session posted, read, tailed, the
gateway killed and restarted; a 401, 403 and 409 each saying its code; an encoded session posted twice, then again after a restart,
read back once).

## The tenant's clients

A tenant reaches the HTTP door with one of three clients, each the door's requests and no
more ([`QUICKSTART.md`](QUICKSTART.md)):

| Client | Where | Made of |
|---|---|---|
| TypeScript SDK | `clients/typescript` (`index.js`, declarations in `index.d.ts`) | `fetch` and a `ReadableStream`; no dependencies, no build; Node 20.16+, Deno 2.1+, Bun 1.2.6+ (the first with `process.getBuiltinModule`, which an encoder needs; not a browser: no CORS, and the key would be the page's); `epoch` and `deleted_below` as `bigint` |
| Python SDK | `clients/python/icecore.py` | `http.client`; the standard library alone; Python 3.10+, a sync API |
| `icecore` | `crates/gateway/src/cli.rs`, a second binary of the gateway's crate | hyper's client and tokio-rustls, both already the gateway's; `ICECORE_URL`, `ICECORE_KEY`, `ICECORE_CA` from the environment |

- **`append` sends an event whole; a `writer` encodes.** `Icecore.writer(stream)` in either
  SDK is its own writer log's encoder, with the Rust codec itself: as WebAssembly in
  TypeScript (`codec.js`, `codec.wasm`, 540 KB with libzstd, built by `clients/codec/build.sh`, by
  `npm pack` and in CI, never committed; the build needs clang for libzstd's wasm32 objects), as a shared library through `ctypes` in Python (`icecore_codec.py`;
  `ICECORE_CODEC`, or `libicecore_codec.so` beside it). Why these, measured against a port in
  each language: `private:results/sdk-codec.md`. A writer sends each event encoded under its key
  (the HTTP door, above), sends the same request again after no answer, 429, 502 or 503,
  sends an append that still failed again before the next one, and goes on in a new log
  (the next epoch, from a reset) after a 409. Its bytes are the Rust encoder's
  (`clients/fixtures/codec.json`, which both SDKs' tests check). The Python wheels carry the
  library, one per platform (`clients/python/setup.py`, CI's `wheels`); not on PyPI yet.
- **An `append` is sent again only after 429.** The door gives an append no identity, and
  refuses over the rate before it stores anything. After any other failure (503, a lost
  connection) the event may be stored, so the SDKs raise and the caller decides. A delete
  is sent again only after 429 too: applied twice, it also deletes a writer that started in
  between. Reads, lists and usage are sent again after 429, 502, 503 or no answer, up to
  `retries` times, each wait twice the last.
- **A tail goes on from its last page.** Each SDK's tail remembers the cursor of the last
  page it gave. When its connection ends, is cut inside a message, says nothing for 45
  seconds (three of the door's "nothing new"), or the door ends it with an `error` message,
  it connects again with `?cursor=`. What ends a tail is an answer the door will not
  change: 401 (a revoked key ends an open tail this way), 403, 400, 404.
- **A refusal is an error of its own type**: `Unauthorized` (401), `Forbidden` (403),
  `RateLimited` (429), `QuotaExceeded` (507), each a `IcecoreError` with the status, the
  door's words and its `code`; an owner's (`claim`, `owner`): `Fenced` (409 `fenced`, the
  newer `epoch`), `Reclaim` (409 `reclaim`), `SeqMismatch` (409 `seq_mismatch`, the next
  sequence number), `Deleted` (404 `deleted`, `deleted_below`), by the body's `code`. An
  owner's append is sent again only after 429, and an SDK never claims again by itself (a
  claim fences whoever claimed since). `icecore` prints one line that starts with the status and ends with status 1.
- **`icecore` prints the door's JSON**, a page a line for `read` and `tail`, so `--cursor`
  takes what a page printed.

Limits.
- No client-side codec, no request compression (above).
- A connection a request (the SDKs and `icecore`): one kept open when a profile shows the
  handshakes.
- `icecore` trusts the CAs in `ICECORE_CA`, or `/etc/ssl/certs/ca-certificates.crt`: no macOS
  or Windows trust store.
- Not published to npm or PyPI; used from a checkout.
- CI runs the SDKs on the runner's own `node` and `python3`, not on the oldest versions
  they name.

Tests: each SDK's `client` tests and a model test against an in-process door (40 seeded
runs of random appends with 429, a 503 after storing and a reset after storing, reads,
dropped tails and messages cut in half, against the list of what was stored);
`cli::props` (an event stream cut anywhere gives the same messages) and the CLI's tests in
`private:crates/cluster/tests/gateway_model.rs` (every command against three nodes, a tail's reconnects
against a scripted door, TLS with a CA of its own); `features/clients.feature` (real
processes: sessions appended by each client and read by another, tails across a gateway
killed and restarted, a revoked key, and the quickstart run as printed).

<!-- /agents -->
## A live feed from a cursor

A reader that follows a session (a UI, a second device) opens a feed of the stream from its
own position (`Subscribe::cursor`, `MeshClient::tail`, `Node::cursor_feed`;
CursorFeed (private:crates/models/src/livefeed.rs)): it is sent what a cursor read from there gives, then every
batch after, per writer log in sequence.

- **It resumes anywhere.** A cursor is valid on every node, and the reader keeps its own
  (`Tail::cursor`: per writer log, the sequence after the last batch it took). A feed that
  ended with its connection or its node is opened again from there through any node:
  nothing twice, nothing missed. It is the only feed of one stream: a request without a
  cursor (the feed from the node's log, from its start or from now, which had no position a
  reader could come back with) is refused, saying so (`Subscribe::decode`, `PEER_PROTOCOL` 6).
  A reader from the start sends an empty cursor; from now, `MeshClient::end` (`Control::
  CursorAt` at `u64::MAX`).
- **It reads its stream, not the node's log.** Each round is one `Store::read_cursor`.
- **A parked feed is a map entry.** While its stream has nothing new the feed waits on the
  stream's own wake-up (`Store::watch`): an append to another stream does not wake it. The
  entry goes with the stream's last feed. A million parked tails cost a million entries and
  no work per append.
- **Woken when a batch can be read, not when it is durable.** A cursor read serves what lies
  below the node's contiguous point (every record before it durable). A batch that is
  durable behind another stream's record that is not yet cannot be read, and the record
  that then makes it readable is another stream's. So the stream's feeds are woken where the
  contiguous point passes one of its batches (`Inner::advance_contiguous`), and where
  retention moves its start (a reader behind a trim reads on from it). The feed registers
  for the wake-up before it reads. The model has a config for each rule turned off, and
  each fails.
- **Through any node.** A node that does not hold the stream carries the feed of one that
  does (`relay_feed`), as for the feed from the log. A token needs to read the stream.
- **Retention.** The stream's own retention is applied before each read, so a feed open for
  longer than the age limit serves nothing past it.

Limits.
- **One stream a feed.** A cursor names writer logs of one stream; with no stream named the
  request is refused.
- **The feed does not say when it has caught up.** A reader that must know asks for the
  stream's end (`Client::end`) and compares.
- **A feed on a node that is still repairing** sends what that node has, in order, and the
  rest as repair brings it: late, never out of order.
- **The SDK's `Consumer` still polls**; the feed is the mesh client's until the gateway
  (plan stage 4) uses it. Not in the Go client.
- **Nodes of a version before this** ignore the cursor and send a feed from now: upgrade
  nodes before clients use it.

Tests: `store::model_watch` (any order of writes, durable batches and trims of two streams:
a feed registered before a read is woken whenever the read would give more; the entry goes
with the last feed), `props_tail` in `private:crates/cluster/tests/cluster.rs` (a tail resumed on
another node misses and repeats nothing, gets nothing of another stream, and leaves nothing
behind; refused outside a token's prefix and without a stream; carried by nodes that do not
hold the stream), `CursorFeed` (`private:crates/models/src/livefeed.rs`) and `features/tail.feature` (real node
processes: the reader's node stopped under it).

## Listing streams

A tenant has a stream per session and may hold no other record of them. `Control::Streams`
(`MeshClient::streams`, `Client::streams`, `icecore-node streams --prefix`) answers with the
names of the streams under a prefix that hold something, in order, a page at a time
(`Node::streams`, `Store::streams`).

- **Any node answers for the cluster.** A stream is on some of the nodes, so the node that is
  asked asks every peer for the names it holds and merges the pages (`merge_pages`). A node
  that has more names than its page says nothing of the names after its last, so the merged
  page ends at the first such name: paging on from it passes over no stream and names none
  twice.
- **A stream is named while it holds a batch.** One that was deleted, one a node gave up
  (it is named by the nodes it moved to), and one whose every batch retention took are not
  named. Each candidate is looked at as a read of it would be: a stream idle on disk past
  its age limit is trimmed then (`Node::expire`), so nothing is named that cannot be read.
- **A token lists what it reads.** A scoped token needs to read the prefix it asks for: the
  prefix must start with one of its own, so it never names another tenant's streams, and
  never the nodes' own (`__...`), which are named only under a prefix that says so.
- **With nodes down, the list is whole or an error.** A batch is acknowledged on two nodes
  (on one, where its stream has one place), whatever the number its stream is placed on:
  a stream created while one of its three nodes was down is on the other two. So a list
  tolerates one silent node where streams have two places or more, and none where a class
  has one; with more silent the request is refused: a short list would read as "that
  session does not exist". A stream written only by a writer that asked for one copy
  (`copies` 1) may be missing from a list while the one node that holds it is silent.
- **Cost.** A page asks every node once (one after another, `Limitation:` in the code), and
  each looks at the streams it has in RAM (trimming those past their age limit, as a read
  would) and reads the summaries from the page's start in name order (`Db::after`: the
  summaries' table is ordered by name). A stream idle on disk is named or passed over by
  its summary alone (it holds nothing, or its newest batch is past its class's age limit)
  and is never loaded: a list puts no stream in RAM and reads no index, however many of a
  tenant's sessions have expired. What is not bounded is the summaries it decodes on its
  way past streams that hold nothing (`Limitation:` in `Store::streams`). A page is at most
  1,000 names. A summary that does not read is an error of the list.

Limits.
- **Not a snapshot.** A stream created or deleted while a caller pages may or may not be
  named. While a stream moves, either of its nodes names it.
- **While nodes go by different lists** the count of silent nodes is the asked node's list's.
- **Nodes of a version before this** do not answer and count as silent: upgrade nodes before
  relying on the list.
- **Names only**: no size, no time of last write, no count. A stream's bytes are
  `Store::stream_bytes` on a node, not yet in an answer.
- Not in the Go client.

Tests: `store::model_list` (the list against the set of streams that hold a batch, through
writes, deletes, absorbed segments, streams out of RAM and restarts, at every page size and
prefix; a summary that does not read is an error), `node::props_list` (paging through any
nodes' pages names every stream once, in order), `props_list` in `private:crates/cluster/tests/cluster.rs`
(five nodes: every node lists a tenant's streams, in pages, with two nodes down; refused with
three down, outside the token's prefix and to a token that only writes; a deleted stream and
a stream past its age limit are not named) and `features/list.feature` (real node processes).

### What a prefix stores

`Control::Stored` (`MeshClient::stored`, `icecore-node stored --prefix`) is the usage meter's
sample: how many streams under a prefix hold something on the node that answers, and the bytes
of their batches (`Store::stored`). A node answers for itself and the asker asks each: a
stream's bytes are on each of its nodes, so a tenant's stored bytes are the nodes' answers
summed and divided by its class's copies, and a node that is down is a gap the meter sees.

No stream is loaded for a sample. A stream in RAM is counted from RAM; one out of RAM from its
summary, less the absorbed segments the node dropped since the summary was written (what the
stream takes off itself when it wakes, `retained`), and nothing at all once its newest batch
is past its class's age limit: the passes trim only streams in RAM, so an idle session's
bytes past the limit stay on disk until something loads it, are gone to every reader, and
are not counted. The list uses the same rules. The cost is
one read of each of the prefix's summaries per sample, which is why the meter samples hourly
and `/metrics` has no such series (the design notes).

<!-- agents -->
### The usage ledger

The HTTP door counts, per tenant, the requests it answered, the events it was acknowledged
(and their bytes as the client sent them), and the bytes of the events it sent to readers and
tails. A tenant is its tokens' first prefix: tokens that share it are one tenant. Every
`usage_interval_ms` (a minute) the gateway appends one record of what changed to the tenant's
ledger, the stream `_usage/<prefix>` of the cluster itself, as its own writer log; every
`stored_interval_ms` (an hour) the record also carries what the nodes say the tenant stores
(`Control::Stored`, summed over the nodes that answered, with how many did). `GET /v1/usage`
(`from_ms`, `to_ms`) sums the records whose interval ends in the period (`usage::total`).

- **Counted once.** A record is a batch under the batch identity rule: its retries are the same
  bytes at the same identity, stored once. A record whose append failed is not written again
  as another record, which could be a second charge: its interval is lost, and a gateway that
  dies loses the interval it was in. Both are the tenant's gain and bounded by the interval.
- **The same whenever it is asked.** A period's usage is a function of the ledger; two periods
  that meet count each record in one of them. A gateway that restarts writes on in the same
  ledger as a new writer log.
- **Not a stream of the door.** No request names a stream under `_usage/` (404, as for the
  nodes' own). A tenant's token must not be given a prefix that reaches it, and the frames
  door does not check that.

- **Logical and wire bytes.** `appended_bytes` is what the appended events hold, as a reader
  gets them back: an event a client encoded itself (`application/vnd.icecore.extents`) counts
  its rebuilt length, so the same event costs the same whichever way it is sent.
  `appended_wire_bytes` is what the requests carried. A record says its format (`v`): one
  without it (format 1, before wire bytes) is refused, naming its format.
- **A fork's copy.** Each batch a fork copies (`POST /v1/streams/<A>/fork`, and Durable
  Streams' `Stream-Forked-From`) is metered as an append of the fork's tenant, its bytes the
  copy's; the copy's reads of the source are not metered as reads (Limitation: count them as
  reads if forks of long streams become a cost).
- **The same in any order, page by page.** A query folds each page of the ledger into the
  period's sums as it reads it (`Usage::add`), and of two samples taken at the same instant
  (two gateways') takes the one more nodes answered, then the larger.

- **Both doors, one ledger.** The frames door (the SDK's) meters to the same ledger as the
  HTTP door (`icecore_gateway::usage::Ledgers`, the gateway's, in `frames::Shared`), by the tenant's first prefix:
  a tenant through both is metered once per request, in one record an interval, and the
  gateway meters whichever doors it opens. There a request is an append, a control request
  or a live feed; an append's events are the batch's, their logical bytes each event's
  (`gateway::logical_bytes`: one of the codec's, a whole or first chunk tag and an event
  `check` takes, its rebuilt length; any other its payload) and its wire bytes the batch's
  (compressed by the SDK). What is read is the logical bytes of the events in the batches a
  read, a fetch or a feed answers; an event read whole after its batch (`ReadEvent`) is not
  counted again.

Limits: an encoded event larger than a chunk (512 KiB) counts its stored bytes through the
frames door, and a chunked event's tag byte is counted in its payload; the limiters of the
two doors are still their own (an append's rate is each door's). What the codec left of the
appends is seen only in the stored sample, which counts every copy. `GET /v1/usage` reads the whole ledger each time
(`Limitation:` in `Http::usage`). A ledger is kept as long as its class says: give `_usage/*` a
retention longer than the longest period anyone bills.

## Context extents: re-sent context stored once

Every request of an agent repeats the conversation so far: 300 public SWE-agent runs hold
399 MB in 8,150 requests, of which about 11 MB is new. The SDK can store each event as what it
adds (`crates/wire/src/extents.rs`, `Producer::set_extents`, `Consumer::set_extents`). The
broker stores, replicates, repairs and trims the result as any events; the one thing a node
does with them is rebuild one on request (below). The
design and its measurements in a lab engine are the design notes, of which this is
step 1; the product's numbers are `private:results/extents.md`.

- **The chain.** An event of a writer log (one producer of a stream) is stored as one zstd
  frame (level 3) with the log's previous event as its prefix (`icecore-codec`,
  `clients/codec`): what the previous event already said costs a few bytes a match (past a
  1 MiB prefix, which level 3 does not index whole, with zstd's long-distance matching: a
  request that repeats the last costs about 0.15% of it at any size), so a
  conversation that grows, drops old output or is edited near its top costs about what is new
  (`private:results/codecs.md`: about 1.6 times fewer bytes than the arena recipes of format version 1,
  which it replaced). The events since a *root*, which has no prefix, form its chain. (The
  names `arena` and `Extents::arena_bytes` are kept from version 1: an arena is now a chain.)
- **Resets.** A chain does not grow for ever: after `Extents::reset_events` events (64) or
  `arena_bytes` (32 MiB of its events) the next event is a root. Every event carries the
  distance back to its chain's root. A new producer is a new writer log (a new epoch), so an
  encoder that lost its state starts a new chain by construction.
- **The format** is in the codec's header: a version byte (2), the distance back (a varint),
  and one standard zstd frame that says the event's length (at most 256 MiB), carries its
  checksum, names no dictionary and ends the event (`frame`: libzstd takes more, such as a
  skippable or a second frame, which an SDK's decoder may not). A change bumps the version; a
  reader refuses a version it does not know, by its number: events of version 1 are not read
  (an `agents/` stream's door still knows them for encoded ones). The bytes then go through the chunk tags of
  "Events larger than a batch" (the mode includes it: a reset of a large request is larger
  than a batch) and the batch's compression (zstd by default).
- **A reader may start anywhere.** One that meets an event it has no arena for (it starts at
  a committed position, a time or the end) reads the log again from that arena's first
  event, rebuilds without yielding up to where it stood, and goes on: at most one arena, so
  `reset_events` events or `arena_bytes`. `cursor` and `commit` are the position after the
  last event yielded, as without the mode. Measured: 3 to 7 ms to the first event from four
  fifths into a session.
- **What it yields is checked.** The frame is checked (`frame`) before a byte is allocated,
  the event gets the room its frame says and no more, and it is yielded only if it is that
  long and its checksum holds. An event that fails is an error of the next `poll`, once, and
  its log is read on from its next root.
- **Retention (the limit of an unchanged broker).** A trim that cuts a writer log inside an
  arena takes bytes the arena's later events name. A reader passes those over, to the next
  reset: retention on such a stream reaches up to `reset_events - 1` events further than its
  limit says, per writer log (`Consumer::passed_over` counts them; it is not an error). The
  node cap trims every stream, so the mode cannot be refused for "streams with a retention";
  bounding the loss by the reset interval is the rule until the broker trims at resets
  (ARCH-NEXT step 2).
- **No dedup ids, no compacted streams.** An event the broker drops takes with it bytes that
  later events name. `send` with a dedup id and `put` are refused: the next `flush` returns
  the error and the event is not sent.
- **A failed append ends the producer.** The broker serves nothing of a writer log past a
  missing batch, and what the producer encoded after the failed batch names its bytes. After
  `flush` or `sync` returned an append's error the producer sends nothing more and says so;
  the caller opens a new one. Events sent since the last `sync` that returned `Ok` are
  unknown, as without the mode. Several batches in flight stay correct for the same reason:
  a reader never sees a batch before its predecessor (`Extents` (`private:crates/models/src/client.rs`) has the rule
  and the two alternatives that fail).
- **One event, rebuilt by a node** (`Client::event`, `Control::ReadEvent`; step 2's first
  part). A reader that holds no arena (a debugger opening one request, a gateway) asks a node
  for the event at a sequence number of a writer log. The node reads the stored event, which
  says where its arena starts, reads the log from there (at most one arena, and at most 64 MiB
  of stored bytes), rebuilds, checks the hash, and answers with the bytes. It answers *gone*
  when retention took the event or its arena's start (asked again as it answers, so nothing a
  trim made unreadable is served after it), and *not here* when it does not hold every event
  from the arena's start: the SDK then asks the next node. The cost is the arena, not the
  event: 1.05 ms at the median for the last 190 KB request of a 50-call session, 0.30 ms
  on the SWE-agent traces (`private:results/extents.md`). `ExtentsRead` (`private:crates/models/src/extents.rs`) has the rules.
- **Memory.** A producer holds its last event between events (and zstd's tables while it
  encodes one); `Producer::extent_bytes` says how much and `Producer::park` lets go of it (a
  session gone idle; its next event is a root). A consumer holds each writer log's last
  event, about 256 MiB over a stream's logs at most
  (`extents::READER_BYTES`): past it the logs read longest ago lose theirs and go back to
  their arena's start when they are next read.

Limits.
- **Opt-in, per stream, at both ends**, like chunking: nothing on the broker says which
  streams are extents streams. A consumer without the mode sees the stored events; one with
  it on another stream reports an error and yields nothing of it.
- **A stream must keep more than an arena.** Retention by bytes that is smaller than one
  arena (a reset stores the conversation whole) trims every arena's start: nothing of the
  stream can be rebuilt, by a consumer or by a node.
- **Unless its class says so** ("A class of extents streams", below), **the node** does not
  know which streams are extents streams, and trims them as any stream: an event whose arena's start is trimmed
  stays on disk, unreadable, until retention reaches it (a consumer passes it over, a node
  answers gone). A stream class that checks recipes at the append, refuses dedup keys and
  trims at resets is the rest of step 2, not built.
- **An event a node rebuilds fits a frame** (about 16 MiB) and its arena 64 MiB of stored
  bytes; larger ones are read with a consumer.
- **A reset stores the conversation again.** With the default 64 events per arena a session
  of 50 requests is stored once; a session of 500 about 8 times. Fewer resets store less and
  make a late reader's way back, and what a trim can orphan, longer.
- **No shared blobs** (a system prompt stored once per tenant, ARCH-NEXT §2): each session
  stores its own. Op 2 of the format is kept for it and refused.
- **Events that share nothing gain nothing**: they cost one pass and under 20 bytes each.
- Not in the Go client.

Tests: `extents::props` (any session round-trips within its limits; any bytes are decoded or
refused; a recipe is accepted exactly when a decoder spelled out the slow way accepts it; a
damaged event is refused; the thresholds), `extents::model` (two writer logs read from any
position, with any trim, in any batches, with little memory, stopping and resuming, against
the rule spelled out; with any events missing), `model` in `private:crates/cluster/tests/sdk_model.rs` (a
3-node cluster with a node down or not), the fuzz targets in `private:crates/cluster/fuzz`,
`Extents` (`private:crates/models/src/client.rs`), `ExtentsRead` (`private:crates/models/src/extents.rs`), and `features/extents.feature`
(real node processes: a restart, retention cutting the stream, a failed append, one request
rebuilt by a node). The rebuild is `rebuild` in the codec's module, with its own property
(an event is rebuilt exactly when the node holds its whole arena) and cluster tests.

## A class of extents streams: retention that keeps an event with its bytes

Until here nothing on the broker said which streams are extents streams, and it trimmed them
as any stream: a cut inside an arena left the rest of the arena's events on disk, unreadable,
until retention reached them. A stream or a class says so now (`"streams": {"acme/*":
{"retention_ms": 2592000000, "extents": true}}`), and the node then keeps a stored event's
arena with it (ExtentsTrim (private:crates/models/src/extents.rs)).

- **Retention cuts a writer log only where an arena starts** (`node::extents::trim_arenas`,
  `Store::trim_stream_below`). What is past the age limit goes, but nothing from the arena
  start of the first event the limit keeps. An event is so kept for up to one arena longer
  than the limit (64 events or 32 MiB by the SDK's defaults), and a reader passes over none.
  A pass reads one batch of each of the stream's logs to see where its arena starts, and
  only when something is due.
- **A writer log gone idle is closed** (`Node::class_refuses`). An append to a log whose
  newest batch is within a margin of its age limit is refused (`Rejected`): a node may
  already have trimmed the arena it would be stored against. The writer starts a new log (a
  new producer), which is a new arena; the HTTP door does so by itself and the event is
  stored. The margin is two retention passes and ten seconds, and at most half the limit:
  more than two nodes' views of what has expired can differ. A node that lacks the batch
  before the one it is handed does not judge (what it misses is newer than what it holds).
- **No dedup ids**: an event with one is refused on the class, since the broker would drop
  it and take with it bytes that later events name. The SDK refuses them first.
- **Kept by age only.** A config with `retention_bytes` or `compacted` on an extents stream
  does not open a node.

Limits.
- **The node cap still cuts any stream**, extents or not, where the cap falls: past the cap
  an extents stream can still hold events without their arena (a reader passes them over,
  as before). Size the cap for what the classes keep.
- **The node does not check a recipe when it is appended.** It reads where an event's arena
  starts and nothing else of it. A recipe that names bytes outside its arena is refused when
  it is rebuilt (by the SDK's reader, by `Control::ReadEvent`), and harms its writer's
  readers only. Checking at the append needs a log's events taken in order, and nothing
  rests on it while the price is per stored byte (the design notes, D4).
- **Batches go oldest first across a stream's logs**, and the first that stays ends the
  trim: one log's arena that is not yet past the limit holds back the younger batches of
  the stream's other logs (`Limitation:` in the code). A session has one writer at a time.
- **A log whose first kept batch holds only the middle of an event** larger than a batch is
  not trimmed until its next event starts a batch.
- **Nodes must agree on the class**, as on any stream's config: a node without it trims the
  stream as any stream.

Tests: `ExtentsTrim` (`private:crates/models/src/extents.rs`) (two nodes whose views of what has expired differ; a
config for each rule turned off, and each fails), `node::extents::model_arenas` (a writer log of
arenas on a real store, trimmed at any age through absorbed segments, streams out of RAM and
restarts: what is held starts where an arena starts, has no hole, and is exactly the
reference's; with a cut at the limit the property fails), `props_extents_class` in
`private:crates/cluster/tests/cluster.rs` (three nodes: a log gone idle closed and a new one taken, a
log in use, one not seen, one past a gap and a stream outside the class not; a dedup id
refused; the SDK's session cut by a pass as of a chosen time reads back as exactly the arena
the limit falls in and on, passing over none), `model` in `private:crates/cluster/tests/gateway_model.rs`
(the HTTP door's event after its log was closed is stored by a new writer) and
`features/extents.feature` (real processes: a session gone idle refused, its successor read
whole once the first has expired).

<!-- /agents -->
## Changing the list of nodes: streams move

An operator adds nodes to a cluster that holds data, or takes one out, by giving every node a
new list of the cluster's nodes: `icecore-node place --cluster cluster.json --nodes nodes.json`
(`Control::Place`, `Node::adopt`; Placement (private:crates/models/src/mesh_b.rs)). Streams then move by themselves: to
the nodes the list adds, and off the nodes it leaves out.

- **A list has a version**, one above the newest any node goes by. A node goes by the newest
  list it has seen: the operator's command sends it to every node, and a node it did not reach
  takes it from a peer in its next repair pass. Of two lists given one version, every node
  ends on the same one. The list is in `<data_dir>/streams.redb` (format 2, `Db::placement`;
  `placement.json` before streams.redb 11, carried into it at the first start) before a node
  goes by it, and replaces the peers of its config from then on, across restarts.
- **A list says how it places streams** (`proto::Rules`): `target_copies`, the `copies` of
  each class, and the number of its placement scheme (1: `placement::nodes_of`). They no
  longer come from each node's config once a list is given. `place` takes the nodes alone
  (a JSON array: streams are placed as the newest list says) or
  `{"nodes": [...], "target_copies": 3, "copies": {"scratch/*": 2}}`. A node refuses a list
  of a scheme it does not know, or of 0 copies: it stays on its own list and takes nothing
  that list does not give it. A node's config still names its classes' retention.
- **The command says which nodes did not take the list**: one that did not answer (it takes
  the list from a peer), and one that goes by another list as new, for which the command
  fails: of two lists given one version the cluster ends on one.
- **Nodes disagree for a while**, each going by the list it has. A node takes a stream's
  batches only if the stream is its own by its own list, so an append through nodes that
  disagree may not be acknowledged until they agree; nothing is stored where no list puts it.
- **A node that is no longer one of a stream's nodes hands it off, then gives it up**
  (`Node::hand_off`, after every repair pass). It asks each of the stream's nodes, by its list,
  which of its batches the node lacks (`Control::Lacks`, by identity), and hands it those. A
  node answers only for a stream that is its own by its own list: one that is ahead may be
  leaving the stream itself, and two nodes must not each give a stream up because the other
  holds it. With every one of them holding all of it, the node gives the stream up
  (`Store::release`): only if it still holds exactly what it handed off, and no write of it
  is in flight.
- **An owned stream's copy goes with its batches**: after them, the node tells each of
  the stream's nodes the log it took and how far it holds it (`LocalNode::handed_copy`, a
  `Control::Own` at that log's epoch), so a node that got the stream by hand-off alone says it
  holds what it took, and a takeover from such nodes numbers on from there.
- **A node new to an owned stream promises nothing until it has settled**: a takeover
  while the stream moves, with the one node the list kept down before the others hand off,
  would read the nodes the list put the stream on, which hold none of it yet, or repair's
  batches with no copy. Each node keeps the lists it went by since it last settled
  (`PlacementFile::since`, format 3); a node not one of a stream's nodes by one of them
  refuses a promise (`Node::owned_control`), and before it settles (`repair_pass`, every peer
  followed) it takes, of each owned stream it holds some of and is new to, the copies of a
  majority of the stream's nodes by each of those lists, the best as a hand-off's word
  (`Node::pull_copies`; a node the list leaves out answers a peer's look, `Control::Owned`).
  A majority of them unreachable for good keeps it refusing (runbooks/replace-a-node.md).
- **One list at a time**: `icecore-node place` refuses a new list while more than one
  node has not settled under the one the cluster goes by, as the controller replaces a node
  only while every other has (`--force` gives it anyway, and says what it can lose). Lists
  given before the cluster settled would need a takeover to read a majority of every list not
  yet retired (OwnedLists `MC_owned_lists_ungated`; spec/README.md, Not verified).
- **A node that takes a stream** also follows its peers' logs again from their start, for
  the batches no leaving node had. A node the list can have given nothing keeps its place in
  them (`gains_none`): one the list leaves out, and one of a list that only gained nodes and
  places streams the same way. What it fetches goes to its log a page at a time, in one
  group commit (`fetch_missing`).
- **Giving a stream up forgets it as if the node had never held it**: its batches, and its
  writer logs' frontiers with them, so the node takes the stream again whole if a later list
  gives it back. Its records below the log's end at that moment are never served again (the
  LSN is in the stream's summary, format version 4); the bytes go when their segments do. A
  delete of the stream still holds, and what the node keeps of the stream outside its log
  goes too (dedup ids, a compacted stream's values). A crash before the next checkpoint may
  bring back what the checkpoint held: the node finds it at its start and hands it off
  again, because the placement says it is done only after a checkpoint that has what was
  given up, and after a repair pass that followed every peer under the list with no error.
  Until then every start looks through the streams and follows the peers from their start.
- **The stream is given up under the list it was handed off under**: a newer list adopted
  meanwhile voids the hand-off, and it starts again in the next pass.
- **A node the list leaves out** hands off everything and holds no stream; it goes on passing
  requests on until it is stopped. A peer's connection is accepted by the peers' token from
  any node id but the node's own: a node that joins asks before the others list it, and one
  that leaves hands off after they no longer do.
- **A delete during a move** asks every node for the stream's writers and counts the answers
  of the stream's nodes: a leaving node may hold writers the new nodes do not yet.
- **Operators see** `icecore_placement_version`, `icecore_streams_leaving` (streams a node is
  handing off) and `icecore_streams_released_total`.

Limits.
- **Clients are not told, but find out.** A client that asks where a stream is learns the
  addresses of its nodes, those it was not given included; a node it was given that left the
  cluster is still in its configuration until someone takes it out.
- **Readers during a move.** A stream's new node answers before it holds all of the stream, as
  a node that restarted empty does: a reader is caught up only when no node has more
  (`Consumer::poll` asks the stream's nodes as the list has them when it asks),
  `Client::end` can be short, and a feed opened on it starts with what it has.
- **A hand-off sends one batch per request**, and asks about 4096 batches at a time. Moving a
  large stream takes as long as that takes. Limitation: batch the requests when it matters.
- **Every stream is looked at once per change** (a read of every dormant stream's summary), on
  every node; a node the list gave streams to follows its peers' logs again from their start.
- **No copy is counted twice, and none is skipped, but the stream is not locked**: a delete or
  a retention pass during a hand-off makes the node hand the stream off again in its next pass.
  Two nodes of a list may not share an address (one node would vouch twice).
- **A node the list leaves out is not asked by a delete**: a writer only it holds survives a
  delete made while it hands the stream off, and arrives with the hand-off.
- **A copy can stay behind**: a batch a node reserved in the instant it gave the stream up,
  or a cleaner's copy written across that instant and replayed after a crash. It is on the
  stream's nodes as well, and the node hands it off after the next list or restart that makes
  it look.
- **A peer that stays unreachable** keeps a node from recording that it is done, so its
  restarts keep looking and following until the peer answers or a list leaves it out.
- **Three versions of the software.** A node of a version before lists ignores `place` (an
  error to the operator's command) and is never told; upgrade every node first. A summary of
  format 4 does not read on a version before it.
- A compacted stream's values that only a snapshot holds (their batches gone by retention) do
  not move: a compacted stream that moves keeps the values its retained batches hold.

Tests: `store::model_release` (a stream given up is gone by identity, feed, read and to the
cleaner, in RAM, absorbed and out of RAM, through crashes; taken again whole; only as it was
found), `props_move` in `private:crates/cluster/tests/cluster.rs` (three nodes grown to five, a node
taken out, the vouching rule, the list across a restart, and a model test: appends, lists
that reach some nodes, repairs and hand-offs in any order against `AckedDurable` and
`Settled`), and `features/moves.feature` (real node processes: nodes added, a node killed on
the way while clients write, a node taken out).

## Replacing a node that stays unreachable

With `replace_after_ms` set on every node of a cluster that keeps the control plane
(`control: true`), a node of the list that has not answered for that long is taken out of the
list with no operator (`Node::replace`, `replacement`, `Command::Replace`;
Replace (private:crates/models/src/mesh_b.rs); service plan, O2). The hand-off and repair that any new list starts
then put each of its streams back on `target_copies` nodes. Off by default.

- **The control plane's leader decides**, in a loop of its own (`Node::probe`, then
  `Node::replace`, every `repair_interval_ms`): each probe asks every peer of the list for its
  list at once and notes who answered. A node is gone when it missed the last three probes in
  a row and its last answer is older than the grace (from the leader's own start if it has
  none). The probes are apart from the repair pass, so a long fetch from one peer, or another
  peer's timeouts, never make a peer that answers look gone. `replace_after_ms` below three
  times `repair_interval_ms` plus `rpc_timeout_ms` is refused at the start.
- **Its rules** (each a switch of the model, with a config that turns it off and fails):
  exactly one node of the list is gone (One); every other answered, goes by the leader's list
  and has settled under it, `handed_off` in its answer, or waits only for the node gone
  (`waits` in its answer: a node killed before its peers settled holds them unsettled until it
  is replaced), the leader too (Settle); the nodes
  left are in as many failure domains as a stream is on, `target_copies` or a class's
  `copies` (Floor). A cluster of three is never cut to two: a node down there stays down
  until it is back or an operator acts.
- **The list goes through the control plane's log** (`Command::Replace { from, nodes, rules
  }`): committed, it is the list of version `from + 1`, and refused if one was committed from
  a newer list (Commit). Two leaders of overlapping terms never give two lists of one
  version, and a leader that looked at an old list gives none. Every node goes by the list the
  state holds (after each probe) as well as by what its peers pass on, so a leader that
  stops right after the commit loses nothing.
- **A node that comes back is not put back.** It is out of the list: it hands off what it
  holds (some of it may be the only copy of a batch acknowledged with it) and stores nothing.
  An operator adds it again with `place`. Adding it back by itself would move streams onto a
  node that just failed, and back off it at its next failure.
- **Operators see** `icecore_nodes_replaced_total` on the leader that did it, a warning in its
  log naming the node and the version, and `icecore_placement_version` move on every node.

Limits.
- **Only a list an operator gave** (`place`, version 1 or more) is ever replaced: the lists of
  the nodes' configs (version 0) are each node's own, and nothing checks they agree.
- **The voters of the control plane stay the config's**: a dead node is still a voter. With
  four voters one dead leaves three, a majority; a second death of four leaves no leader, and
  nothing more is replaced.
- **A false positive spends the margin.** A node cut off from the leader for longer than the
  grace, while up, is taken out like a dead one (it hands off when it is back). If another
  dies before an operator adds it back, the cluster may be at `target_copies` nodes with one
  of them dead, which no rule cuts: the grace is the knob (`MC_replace_heals` checks the
  return to calm after one death; a cut beyond the grace is a fault of its own).
- **One at a time, and only once settled**: a second node is replaced only after every node
  has settled under the list without the first. A batch acknowledged on two nodes is on one
  until repair copies it; a second death in that window loses it whatever decides.
- **Every node must know `Command::Replace`** before any sets `replace_after_ms`: a node of a
  version before it cannot read the control plane's log once one is committed. A snapshot
  with a list and nothing of the audit log is format 3 (with both, 4: "The audit log"); one
  with neither is written as format 2 was, byte for byte, so a cluster that never replaced a
  node rolls back and forward as before. A tenant that names an archive destination
  (`Command::SetArchive`) makes it format 5, with a list or audit records or not: a node of a
  version before 5 refuses it rather than read it without the destination. Each format holds
  what those below it hold, and a snapshot is written in the oldest one that holds it.
- **Do not run `place` while `replace_after_ms` is set.** An operator's list is not in the
  control plane's log: one given at the moment the leader commits a replacement can make two
  different lists of one version, and the cluster ends on one of them by its rank (the
  operator's command says which nodes did not take it). Remove `replace_after_ms` (a rolling
  restart), then `place`, then set it again. Routing `place` through the log is not built.

Tests: `node::model_replace` (`replacement` and the commands on a simulated cluster of 4 to 6
nodes that stop, start and pass their lists in any order, any node deciding as if it led,
against the Replace model's invariants and its rule), `tenants::model` (`Replace` refused exactly
when the model's Commit says), `features/replace.feature` (real node processes: a node of four
killed and replaced, its stream back on three nodes and readable from each, the node back and
holding nothing; a node of three killed and not replaced).

## Placement and membership: what was considered and left

A review of the two changes above (the numbers are in `private:results/mesh-options.md`).

Left as they are, each for a reason:

- **Rendezvous hashing.** Against a ring of 64 or 256 virtual nodes it spreads streams more
  evenly at every size measured (max/mean 1.02 against 1.16 and 1.09 at 32 nodes) and moves
  the ideal share when a node is added. It costs a hash per node per lookup: 0.8 µs at the
  32-node cap. A ring's one advantage, that a node shares streams with few others, does not
  appear below about 300 nodes.
- **An operator's versioned list, spread by pull.** Every node asks every peer for its list
  each repair pass, so a list given to one node reaches all within a repair interval. No
  failure detector evicts a node by default: with acks on 2 of 3, a false positive would
  start copying a node's data. `replace_after_ms` turns one on, with a grace (below).
- **The newest version wins.** Lists are not merged: a merged list is one no operator wrote,
  and adopting it moves data. The loser of two lists given one version is told (`place`).
- **Passing requests on.** Any node answering for any stream is the mesh's promise; a client
  that asks where a stream is rarely needs it.
- **The client does not send to all of a stream's nodes itself.** A prototype was 11% to 19%
  faster at the median. But the broker's dedup is decided once, by the node that accepts a
  batch; with every node deciding alone, two batches carrying one dedup id can be cut
  differently on two nodes. It would also triple a client's egress and open the replicate
  path to clients. Worth another look for classes with no dedup window.
- **No Merkle trees.** A writer log is append-only: its frontier already says what a node
  holds of it.
- **Delete records on every node.** Deletes are rare, and a delete that travelled with its
  stream could be handed back by a node that missed it.

Not built, in the order they are worth building:

0. **A controller that replaces a node**: built, off by default ("Replacing a node that
   stays unreachable", above).
1. **A stand-in when two of a stream's nodes are down**: the next node in the stream's order
   takes the batch and hands it back (`hand_off` already hands off what a node holds and is
   not a node of). Writes then survive any two nodes down in a cluster of five or more, with
   no failure detector. `Confined` and `Client::end` change; model it first.
2. **A vouch by range**: one digest of a writer log's identities per request when the nodes
   agree, `Control::Lacks` pages only on a mismatch.
3. **A removal tells the nodes that gain a stream which streams to fetch**, so they need not
   follow every peer from its start.
4. **Reader positions on the stream's nodes**, and an inventory filtered for the asker: today
   every commit ends up on every node, and a node reads the inventory of streams it does not
   hold.
5. **Weights and per-prefix pins**: new placement schemes, which is what the list's scheme
   number is for.
6. **More than 32 nodes** (the ack's node bitmask).
7. **The Go client's producer asking where a stream is**, as the Rust SDK's does (its consumer
   does).

## Upgrading and rolling back

A cluster is upgraded one node at a time: stop the node, replace the binary, start it, wait
until it answers and repair has brought it what it missed, then the next. Nodes of the
release before and of this one serve one cluster together meanwhile. Rolling back is the same
steps with the older binary.

The release rule:

1. **A release reads every format the release before it writes** (segment, index, manifest,
   stream summaries, floors, the wire). Each format's older version has a read test.
2. **A release refuses a format newer than it knows, loudly, and never misreads it.** A node
   rolled back across a change of the stream summaries' format does not start: `streams
   database: the checkpoint does not decode`, naming the format it found. A summary of version 6 (a
   stream with retired writer logs) is refused when the release before wakes its stream (`the
   summary of stream ... does not decode`); the checkpoint is version 4 unless a delete is
   still to be followed to the disk (stage 12b, "Deletes followed to every copy"): then it is
   version 8, which the releases before refuse, so a node cannot be rolled back while
   anything is doomed (`icecore_deleted_oldest_seconds{copy="disk"}` reads 0 when it can). A
   summary of version 8 (a writer log out of order with its highest LSN, stage 12b) is
   refused the same way as one of version 6 when its stream wakes. Rolled back with its `streams.redb` rebuilt, a node starts with nothing doomed: the
   deletes its log holds are applied again only where their floor is not in a summary
   (`reapply_floors`), so what they doomed is not followed until an operator deletes the
   streams again.
3. **Rolling a node back across a format change needs that format's file rebuilt.** For the
   stream summaries: remove the node's `streams.redb` and start it; the older release rebuilds
   the summaries from its log (they are a cache of it) and serves. Not across format 11:
   `streams.redb` then holds the owned streams' fences and the adopted list too, which no log
   rebuilds, so such a node is replaced empty instead. A change to the segment,
   index or manifest format cannot be rolled back this way: such a change ships in one release
   that reads it before the release that writes it, so that the release before can still be
   returned to.
   **The exception, segment format 2: this release cannot be rolled back.** It reads
   segments of format 1 and writes format 2 (each record with its batch's accept time) from its
   first start, so once it has started on a node, the release before cannot read that node's
   data: it refuses to start, naming the segment and its format, and writes nothing. No release
   with data in service came before it. During the rollout from peer protocol 6, a node of 6
   may take a batch within 8 bytes of a segment's room that a node of this release cannot log
   (its records' header is 8 bytes longer): this release refuses that copy, so the batch stays
   on the nodes that took it (in their segments of format 1, which still read once they are
   upgraded), short of its copies. Only a segment size near the frame limit lets a batch come
   that close to a segment's room.
4. **Nodes before clients**, and every node before a feature of the new release is used
   (a config field, a request or a record the older nodes do not know: each is refused or
   ignored by them, and the section of each feature above says which).
   Zstd batches (`PCZ3`, the SDKs' default from the release that brings them) are one:
   nodes, then readers, then producers. A node before them refuses a zstd batch on an
   append and on a replicate (`bad batch magic`), and a reader before them errors on one.
   Once producers write them, a node rolled back to a release before them cannot read the
   zstd batches it holds: roll back the producers first (`set_batch_codec(Lz4)`), and
   the nodes only once retention has taken every zstd batch.
   Batch format 3 (`PCB3`, `PCZ4`, `PCZ5`: a 64-bit identity) is one too, with no
   rollback: a node before it refuses one (`bad batch magic`), and its log of segment format 3
   (a record's 64-bit tag) is refused by a node before it, by name. Roll every node, then the
   producers. A node of this release reads the batches and records of formats before it, each
   named by its 32-bit identity as it was.
   The SDKs of the same release send a dedup id as itself (up to 1 KiB; a longer one as its
   16-byte xxh3), where those before sent its 8-byte xxh3: the two are other keys to a
   node, so an event an SDK before sent and one of this release sends again under the same id
   are both stored, and nothing says so. Switch a producer's SDK once nothing it sent is still
   to be retried: drain it (`sync`, every send acknowledged) and stop it, or wait out the
   stream's dedup window (`dedup_window_ms`), before it starts on the new SDK.
5. **A config section renamed is read under its old name for one release.** `archive`,
   merged into `object_store` (the design notes, U5), is read as `object_store`
   field for field (its `pack` dropped: the store always packs), and the node warns `archive:
   read as object_store; rename it, the next release refuses it`; a config with both is
   refused, naming them. `"packs": null` and `"archive": null`, which `init` of the release
   before wrote, are read as absent. Rename `archive` to `object_store` before the next release.

Not rolling changes, each a stop of the whole cluster or a second listener: turning TLS on
(every address changes at once, "TLS" above), adopting `peer_token` (a node that has it
refuses a peer that does not, "Tenants: scoped tokens"), a new CA (read once), and a new
version of the control plane's messages (3, the release that rejoins a node whose `control/`
directory was lost; 4, the hand-off of a leadership). Nodes of two such versions exchange no
control-plane message, so a `control: true` cluster rolled one node at a time has no control
plane while neither version has a majority.

Config defaults that changed (a config that names the field keeps what it says):
- **`fallocate_spares`**: unset, a write-caching node (`flush_delay_ms` > 0) reserves its
  spare segments by `fallocate`, a node that fsyncs every group zero-fills them. Configs
  that `icecore-node init` wrote before carry `"fallocate_spares": false`: on a write-caching
  node that keeps the zeros between its deferred fsyncs (ack p99 up to 2x), the node warns of
  it at the start, and `icecore_spares_zeroed_total` keeps rising. Remove the line from each
  write-caching node's config. Whatever it says, a write-caching roll that finds no spare
  reserves its segment by `fallocate` (an earlier change zero-filled it on the WAL thread: 1.3-2.2 s stalls).
  On a fast NVMe-class disk, `fallocate_spares: false` buys write-caching throughput back (CI's
  perf gate: about 16%), at the cost of the zeros between the deferred fsyncs (on a slow disk,
  ack p99 up to 2x); a roll still never stalls on them.

Tests: `features/upgrade.feature`, on real processes of both releases. On every pull request,
a node of this release beside two of the previous one (until a release is tagged:
`origin/main`, and on main itself its first parent, so that the two are never one commit;
`private:scripts/previous-node.sh`), written and read through, and rolled back; nightly,
every node rolled in turn under a writer, with every acknowledged batch served by a node
that is up while one is down and by every node after repair, then one rolled back. (A node rolled
back across the summaries' format 4, pinned to the release before an earlier change, was a scenario until
the formats before the oldest pinned release, the parent of an earlier change, were dropped: no release
kept crosses a format change now; the pin to the parent of an earlier change, a release before frames of
replicates and appends, went with protocol 0: a node or client now refuses a node whose hello
answer says a peer protocol below the oldest it takes (3; it speaks 4), naming it.) Not tested: an upgrade that skips a release, the
control plane's log and the gateway across versions (the previous release has neither), and
a rollback with streams out of RAM at scale.

## Session packs (retired)

The `PCPK` packs store (icecore-node's `packs.rs`, `NodeConfig::packs`, a class that said
`pack`) is gone (the design notes, U6, decision O3): a class's streams leave the
nodes' disks for the object store as tiered streams ("The off-site archive, and a restore",
"Tiered streams"). A config that still names `packs`, or a class that says `pack`, is refused at
the start by name, and a stream's summary that says a log of it is packed (`LogSum::packed`,
summary version 5) is refused wherever it is read: nothing reads that store's objects.

## A reader's cursor across writer starts

A cursor names, per writer log it has read, the sequence it reads next, and every start of a
producer is a new writer log `(writer, epoch)`. A reader that only added to its cursor named a
log per start of every writer of its stream: past `MAX_CURSOR_LOGS` (4,096) every node
refused it, and its group's commit of it, for good. A producer that crash-loops at
Kubernetes' backoff starts that often in about two weeks.

- **A writer's older epochs fold into one entry** (`Consumer::fold`; the
  CursorBound model). Once its cursor names a quarter of what a node takes, a reader asks each
  of the stream's nodes (`Control::Ends`) for each log's end, reserved batches counted, and
  where retention took it to, and for the epoch of each writer below which it takes no
  batch. Per writer, the epochs below the lowest of those that the reader, or retention,
  stands at the end of on every node are dropped from the cursor, and the newest of them stays
  as the writer's mark (its sequence `store::FOLDED`): an epoch at or below it the cursor does
  not name is read to its end (`store::position`). One below the mark not at its end on every
  node stays named. A cursor names about a log per writer, however often each starts, and none
  that retention took.
- **A writer name is one producer at a time.** A node takes no batch, from a client or a peer's
  replication, of an epoch below the newest of its writer it holds a durable batch of
  (`Store::reserve_fenced`), and a retry of one it holds is refused too, not a copy: a process
  still sending on an older epoch is refused once the newer one is stored, as Kafka fences a
  zombie producer, and so is an older epoch whose clock was behind. Refused, not a conflict:
  nothing yields to a majority for it. Repair and a hand-off (a replicate whose origin has
  `proto::HANDOFF`) are not fenced: what they copy was durable on a peer, and may be
  acknowledged. The newest epoch comes from the logs' frontiers and the retired logs' records,
  so retention, a dormant stream and a restart keep it; a delete's floor resets it. The nodes'
  own streams (`__`) are not fenced.
- **What it rests on.** Fewer than `copies` of the stream's nodes may start with nothing (a node
  added, a replacement, a lost disk, an unsynced tail lost at a power cut) between a fold and
  repair bringing them back: such a node takes an older epoch's batch, and only `copies` of
  them could make it acknowledged. That many losing what they made durable loses acknowledged
  batches anyway.
- **A cursor kept from before reads on.** A group's or a checkpoint's cursor longer than a
  node takes is folded before the reader's first read; a fold is tried before every read, at
  most once a second, while the cursor is near or over the cap (a node down holds a fold up,
  and a cursor over the cap its reads). A commit of a cursor no read would take is refused when
  it is made.
- **The Go client folds as the Rust one does** (`Consumer.fold`, the same requests), tested by
  the Rust fold's tests ported to Go and against a cluster.
- **A live feed is opened from a folded cursor.** A feed's position (`Tail::cursor`) names a
  log per writer start it has seen; `Client::tail` folds a cursor of a quarter of the cap or
  more (the same `Control::Ends` and rule) before it opens the feed, so a feed opened again
  from where one ended goes on past any number of starts (`a_feed_goes_on_past_more_writer_
  starts_than_a_cursor_names`). The gateway's tail reads with a consumer, which folds.
- **The HTTP door takes a position of at most what a node takes**: a token of more than
  `MAX_CURSOR_LOGS` logs, or over `http::MAX_CURSOR_BYTES` (256 KiB), is refused (400, saying
  which) before anything is sent to the nodes. A URL holds at most 64 KiB (hyper's and the
  clients' libraries' limit on a URI), about 1,400 logs of short names; a tail resumed by
  `Last-Event-ID` can carry the rest.
- **Upgrades.** A node of a version before this refuses `Control::Ends`, and a reader folds
  nothing while one of the stream's nodes does. Once readers have folded, a node rolled back to
  a version before this reads a folded cursor's epochs under the mark from their start (it
  takes the mark for one log at its end), and takes an older epoch's batches again: roll back
  the readers' cluster only to this version or later. A hand-off to a node before this is
  refused (it is not the peer's id) and is tried again until it is upgraded.

Limits: writers named anew at every start are not bounded (the gateway names its writer per
process start, which is a deploy, not a crash loop); a feed that stays open is not folded
while it runs: the node's in-memory cursor of it grows a log per start it sends, which costs
its reads, not a refusal, and the client's (`Tail::cursor`) is folded when a feed is opened
from it.

## The off-site archive, and a restore

The nodes of a cluster are in one place. The archive is what is left when the cluster is gone (the design notes, O3;
`Archive` (`private:crates/models/src/archive.rs`) is the model, written first; `private:crates/cluster/src/archive.rs`).

```json
"object_store": {
  "url": "s3://backups/icecore-prod",
  "destinations": { "eu": { "url": "s3://acme-eu/icecore" } },
  "interval_ms": 5000, "timeout_ms": 10000, "takeover_ms": 30000, "compact_grace_ms": 60000,
  "split_stream_bytes": 2097152, "upload_bytes_per_sec": 52428800, "upload_burst_bytes": 16777216
}
```

One config of the store (the design notes, U5): `url` is the default
destination, and `destinations` those a tenant can name, by `object_store`'s urls and options
(anything `object_store::parse_url_opts` takes; `file:///dir` for a mounted filesystem, which
the node has sync each object and its directories before a PUT is answered), credentials in the
options or the `AWS_*` variables. Every node of a cluster has the same. With no
`object_store` nothing changes on any path. A Community node takes `object_store` and refuses
`takeover_ms` and `destinations` by name: they are a cluster's.

**Packs** (private:results/archive-packing.md, `private:crates/models/src/archive_pack.rs` is the model,
written first; the archive's only objects). A pass puts one object a
scope of every new chunk of the logs it archives (`<scope>/pack/<ms>-<node>-<n>.<bytes>`),
not an object a log: at 50k quiet streams that is a PUT a pass, not a PUT a stream. The pack's
index (sealed by a checksum of its own) names each chunk's log, range, generation and offset;
a chunk is the same self-validating object as before. A pack holds other logs' chunks, and
after a move other archivers' logs, so no archiver removes bytes from one: it records what it
decided as marks in its next pack (a log's delete, how far retention dropped it, and on a
replaced batch the log's next generation). A restore leaves out a log a pack marks deleted,
begins each log at the highest floor the store holds, and takes the newest generation of each
sequence. A node learns where its logs are archived to from the packs' indexes at its look at
everything, and archives nothing before. Each node compacts the packs it put, and the
first fresh node those of a node that is not (`archive_pack`'s `owners`: two compactors never
of one pack), judging from the marks alone: at its look at everything a pack with nothing live
goes, and one with fewer live bytes than `pack_live_percent` (50) is put again with them; a
node's own packs with a deleted log's chunk are put again at once once its tomb is in the
store, and while a node is away the first fresh node looks at its packs' scopes each pass, so
the deletion bound holds with packs (`delete.feature`). `icecore_archive_pack_live_ratio` is
the packs' share of live bytes: 0.90 at 50k quiet streams under a minute's retention, the packs
1.11 times what a restore takes.

**A node alone's object store** (`object_store`; the design notes, U3; the
`Tiered` model, `private:crates/models/src/tiered.rs`). The packs, their read-back and compaction are
`icecore-node`'s (`crates/node/src/tier.rs`, a `Packer` the archive's destination is too). A
node with no cluster (the Community node) puts its streams' durable batches in packs of the
same layout by passes of its own (`interval_ms`), and records each chunk in `REMOTE`, a table
of `streams.redb` (the log, the chunk's end: its pack's number in `PACK_NAMES`, its range and
offset, its generation, when its last batch was accepted), only once its pack reads back. It
looks at all the store holds at its first pass, after a PUT it does not know landed (torn, or
its answer lost), and an hour apart: a replaced node, and a pack whose answer a crash or the
network took, are taken into `REMOTE` from the packs whose index reads and whose chunks decode,
and the rows of a pack whose index no longer reads go (what it held is put again). A delete and
retention are marks in its next pack, their rows dropped once it reads back; a pack the delete
leaves holding the deleted log's bytes is put again at once, one with nothing live left goes at
once, and one put again for space alone waits for the look at everything; an old pack goes
`compact_grace_ms` (60 s) after `REMOTE` moved to its rewrite. A backup of the node's disk
says the store is not in it.

**One sync loop** (the design notes §6.2; the `SyncLoop` model,
`private:crates/models/src/sync.rs`, written first). A node alone's passes and a cluster's
destinations' are one loop (`tier::Sync`): each log, the packs it fills, the compaction its
marks call for, the old packs reaped; what differs is the owner (`tier::Owner`): a node alone
owns every log of its one store, a destination the streams it is the first fresh node of,
within its look, and drops a copy of a dedup id it holds. **Stream splitting** (§7.2): a
stream that puts at least `split_stream_bytes` (2 MiB; 0: never) in a pass's pack goes to a
pack of its own, marked so in its head (`PCAP` 3, `SPLIT`; a pack of 2 still reads, as shared),
which compaction never puts again for space: the stream's retention removes it whole, and the
quiet streams' packs are left as they were. **The upload limit** (§7.2): every background PUT
of the node (packs, compaction, the export's files) keeps to `upload_bytes_per_sec` past a
burst of `upload_burst_bytes` (two chunks), so a backlog does not take ingest's disk and
network; it is lifted while the disk write gate is closed, as a tiered stream's disk then
drains only by uploading. None (the default): no limit.

**In a cluster** (U5) the archive's pass is the uploader: the first fresh node of each
stream's list puts it, and the node's own uploader puts nothing (`LocalNode::uploads`; it
serves cold reads and a tier stream's delete). What the store holds of a log is the node's
`REMOTE` table there too, not a map in memory: a pack the archive puts is recorded once it reads
back (`Uploader::record`, through which both write), compaction moves its rows
(`Uploader::moved`) and removes the old pack `compact_grace_ms` later, and the look at
everything takes what the packs' indexes say (`Uploader::take`) before the node puts anything
(a node restarted behind its peers takes their pack and puts none of what it holds), of
the logs it archives and of the tier logs it holds. A node holding a tier log another node puts
looks at the log's scope each pass until `REMOTE` names all it holds of it, so it trims the log
and serves its cold reads too. A tenant's destination's packs are named in `PACK_NAMES` after
its name. The archive's index of dedup ids is off for a tier stream: its chunks are its cold
reads, the bytes the node holds.

**Tiered streams** (`tier: true` on a stream or class, with `retention_ms`; U4). Such a stream
stays in the store past its age limit on the node: local retention drops of each writer log
only what ends within the chunks `REMOTE` confirms, contiguous from its first
(`tier::trim_tiered`), so with the store away nothing more of it leaves the disk. A cursor
read that stands below what the node holds of a log (trimmed, or a log only the store holds:
a node replaced empty) is served the chunk `REMOTE` names there, by a ranged GET of its pack
(`Uploader::read_cold`), its batches byte for byte as the node took them; a pack gone under
the read (compaction's rewrite moved `REMOTE`, and the grace ran out) or a chunk that does not
read is looked up again, and read while the look-up names another pack, and one `REMOTE` still
names is looked for in the store (the scope's packs adopted) once; else the read is refused,
to be tried again. A node reads cold only once it has looked at all the store holds since it
started. The store keeps a
tier log for good, or until `remote_retention_ms` past each chunk's last accept time: the
uploader's floor mark and each chunk's `begin` are the log's remote floor (never past what the
node still holds; a quiet log's is put at the look at everything, an hour apart), compaction
drops below it, and a read from the start begins there. A delete
of a tier stream adopts the stream's scope from the store and takes its logs' epochs before it
picks the floor, and is refused ("try again") while the store does not answer. A stream not
tiered is mirrored: its retention and deletes go on whether the store answers or not. A node
is refused `packs` (the retired packs store, by name: "Session packs (retired)"), a tier class
without `object_store`, and the node's own `retention_ms` beside a tier class. `Class::tier` keeps its JSON name `pack`;
`Class::remote_retention_ms` takes the control snapshot to format 7.

<!-- agents -->
An extents session's event is rebuilt from all its log's chunks.
<!-- /agents -->

- **A stream is in the archive once.** One of the stream's nodes archives it: the first of
  the stream's list (`placement`) whose heartbeat in the destination is fresh. A batch on
  three nodes is in the store once, not three times (measured below).
- **There is no failure detector but the store.** Each pass a node puts its heartbeat
  (`<url>/_/nodes/<id>`) and lists the others'. One whose heartbeat is more than
  `takeover_ms` older than this node's own, by the store's clock alone, is taken for gone,
  and the next node of each of its streams' lists archives them. No node asks another
  anything, and no clock of a node is compared with another's. A pass goes by that look
  for three quarters of `takeover_ms` from before its heartbeat's PUT, and makes a call
  that puts or removes only if the call's deadline ends within it (Deadline: past it, it
  puts nothing more and the next pass looks again; a config whose two deadlines do not fit
  in that, or whose `interval_ms` is not below `takeover_ms`, is refused), and a node new to the heartbeats (started, or back from its own
  lapse) archives nothing of its own until each other fresh node has put a heartbeat
  again (Handover: one may be in a pass by a look that did not have it, and would put
  under what the new archiver prunes).
- **The unit is a chunk of one writer log**: the batches of some of its sequences as the
  nodes store them, each with its own CRC, in a pack under `<url>/<scope>/pack/`. `<scope>`
  is the stream's tenant, or `_` for a stream of no tenant. A log's batches are the same
  bytes on every node, so a chunk's range means the same whoever put it: a node that takes
  over reads the packs' indexes and goes on from the log's last chunk's end (Resume), never
  from the log's start. A chunk has a magic, a version (`archive::VERSION`, 3), its log,
  its range and a CRC-32C, and is refused under any other range, cut, or with a byte
  changed. A pack's length is in its name: an object of another size is no pack (a PUT that
  left less than it sent), and is removed by the node that lists it. An object of any other
  name (a writer log's object of its own, of an archive before packs) is not the archive's:
  a restore refuses it.
- **A pass** (the model's rules), per destination: the heartbeat; then each log with
  something appended since the last pass, if this node is the stream's archiver: the log
  is made durable (under write caching a crash would take back what a chunk holds), and
  only what that sync made durable is put: a batch logged past the LSN it returns, written
  meanwhile, replaced or copied, waits for the next pass (Bound). What the node holds past
  the store's last chunk is put in the pass's pack, and the pack read back
  (Confirm, Reads), up to what the node holds without a hole (past one it waits for
  repair). A PUT that fails makes the node forget what it knew of the packs, and look at
  everything again. A node that sees its own heartbeat was stale, or the heartbeat of
  a node that was not fresh, forgets all it knew of the store and looks at everything
  again (Lapse, Yield: the model found the second; a node that had stood back for another
  went on from where it had been).
- **A takeover's overlap is bounded, and counted.** While a node is taken for gone and is
  not, two nodes may put the same sequences under different names, until the first looks
  again: one pass at most, since a pass begins with the heartbeat
  (`icecore_archive_takeovers_total` counts each time a node looked at everything again).
  A restore takes a batch once whichever chunk it reads it from.
- **The archive follows the nodes.** A chunk whose every sequence the archiver has
  trimmed is said dead by a floor in its next pack, the lowest first (Lowest: so that what a
  trim leaves is never taken for a missing object); a deleted stream's chunks by a tomb at
  the archiver's next pass (Gone), and compaction removes their bytes, which is how a delete
  reaches the archive: nothing of it is left to restore. A batch a node replaced with the majority's bytes (`yield_to_majority`) has
  its log put again. Logs that nothing is appended to are looked at once an hour, and
  whenever the nodes that are fresh change.
- **Nothing waits for the store.** A pass is a task of its own. An append is acknowledged
  as before, retention never waits (a full disk stops appends), and a store that is away
  costs the recovery point, not availability. What a node drops before any chunk held it
  is counted (`icecore_archive_skipped_total`), and the log goes on in the store from
  where the node has it. The count starts where the store's chunks of the log end, or,
  with none, where the node held the log when a pass first looked at it, so a log's first
  chunk counts too; a log the node had trimmed before then, with nothing in the store,
  begins where the archive cannot vouch for (`icecore_archive_unknown_starts_total`).
- **A destination per tenant.** A tenant's record in the control plane names a
  destination (`icecore-node tenant --id T --archive NAME`; a name, never a url or a
  credential: the state is replicated and logged). Its streams go there, under
  `<tenant>/`, with its part of the control plane's state beside them (`<tenant>/tenant`:
  its class, its keys' digests, its revoked keys' ids), put by the first node that is
  fresh when it changes and once a minute whether or not (a node taken for gone may put
  an older state after it, and die). Streams of no tenant, and the ids of deleted tenants
  (`_/control`), go to the default. No object holds two tenants' data.
  A node refuses the command that names a destination its config lacks; one that finds
  such a name all the same (a config that lost the entry) archives that tenant's streams
  nowhere, never in another's place, and says so
  (`icecore_archive_unconfigured_total`). A node archives no tenant's stream before it has
  confirmed its copy of the tenants: it cannot say where it goes. Name the destination
  before the tenant's first key is issued: a node takes a key only from a copy that has
  the name too.
- **A tenant that names another destination**: what the nodes still hold of its streams
  is archived there, from each log's start on the nodes, and its part of the control
  state goes there (the old one is removed once the new destination holds it); the chunks the first destination holds stay until they are removed
  there, and a restore does not read them (it takes a tenant's streams from the
  destination the restored state names).
- **A stream of no tenant** whose name looks like one (`app/events` on a cluster with
  tenants, by a client's token) is archived in the default destination under that
  scope, and restored as any stream of no tenant's.
- **A deleted tenant** is archived nowhere from then on (not in the default's place), its
  packs and its part of the state are removed from its destination at the next look at
  everything (a change of the deleted tenants starts one); a destination a tenant named
  before keeps its old chunks with a mark (`<tenant>/moved`) that a restore goes by
  where the restored state does not name that destination (by url, or a tenant it does
  not know); one named again keeps the mark until its next look at everything, and its
  chunks are restored meanwhile; `restore --from` takes the deleted tenants' ids from the
  config's archive (it refuses if they do not read); and
  a restore brings back neither it, its keys nor any of its streams: its id is replayed
  as created and deleted, so that it is not given out again.
- **Each destination is passed by itself**: one that does not answer holds up no other,
  and the series are per destination.
- **A dedup id once** (private:crates/models/src/dedup_read.rs): the log may hold an id twice (a
  failover's retry). For a stream with a dedup window, a pass keeps an index of the ids it put,
  each with the copies (log and sequence) it kept and when the node took each, and puts a copy
  of another batch within the window of one it kept with its event dropped (`Batch::without`:
  identity and sequences stay), its own copy again as it was (a retry after a failed put). A
  pass meets a stream's logs one after another, in no order of time, so only the two times
  decide, whichever came first: two events of one key a window or more apart are both archived
  (an earlier change's review). A node that takes the stream over rebuilds the index from the archive's
  chunks, each id timed by when it took the batch (never when it was put); one it does not hold
  yet it cannot time, and holds none (a copy may be kept). Every bound is a copy kept, never an
  event lost. `icecore_archive_late_copies_total`, and at the index's cap
  `icecore_archive_ids_dropped_total`.
- **What an operator reads** (the design notes), each by `destination`:
  `icecore_archive_lag_seconds` (how long ago the oldest batch was logged that this node is
  to archive there and has not), `icecore_archive_failures_total`,
  `icecore_archive_skipped_total`, `icecore_archive_unknown_starts_total`,
  `icecore_archive_late_copies_total`, `icecore_archive_ids_dropped_total`,
  `icecore_archive_takeovers_total`, chunks and bytes; the
  alerts `IcecoreArchiveBehind`, `IcecoreArchiveFailing`, `IcecoreArchiveSkipped` and
  `IcecoreArchiveUnconfigured`; the design notes.

**A restore** (`icecore-node restore --config node.json [--tenant T]`, on every node of an
empty cluster before it is started; then `icecore-node restore-tenants` once;
the design notes) reads the store alone, every destination of the config, or
one tenant's prefix:

- Every writer log of the streams that are the node's by its list goes to its log as a
  repair's batches do: under its identity `(stream, writer, epoch, first_seq)`, so a
  producer's byte-identical retry is a duplicate and other bytes under the identity a
  conflict.
- **Where a log begins, and what must be there** (Begin). Of a log the run of chunks that
  reaches its newest sequence is taken, from where the newest chunk says the log began on
  the node that put it. What lies under a hole below the run is passed over (a node
  dropped it before it was archived). A chunk of the run that does not read, with no
  other that holds its sequences, fails the restore; so does a run whose lowest chunk
  says the log went on below it while the store lists chunks under the hole: an object is
  missing, and a missing object is not a shorter archive. `--lossy` goes on and prints
  what it passed over; an error of the store itself (no answer) fails it either way.
- A node that holds anything is refused, and a name under the prefix that the archive did
  not write fails the restore: it may be a chunk someone renamed.
- **Tenants and keys** come back as the commands that make each tenant's part of the
  state (`State::commands`): a key is issued again under the digest of its secret, so the
  key a tenant holds opens its streams; a revoked key's id is issued and revoked, and a
  deleted tenant created and deleted, so neither id is given out again. One tenant alone
  comes back with its own part. `restore-tenants` returns once every node lists them.
- **Each part comes back whole** (`State::restore_commands`, RestoreTenants (private:crates/models/src/archive.rs)):
  a tenant's commands, and the deleted ids', are committed as one `Command::Restore`, all or
  none. The new cluster archives its state again from its first pass, and a pass between
  two commands put a part without the tenant's keys (one naming no destination yet, so in
  the default destination, home there by what it said, and newer than the whole part in
  the tenant's own) or the deleted ids without some: a cluster lost before the next pass
  was restored without them. A `Restore` is refused by a node of a release before it: a
  restore is into an empty cluster of this release.
- **A restored cluster archives where it was restored from.** Its nodes hold the same
  logs under the same names, and go on from what the store holds.
- Measured (`features/archive.feature`, a debug build, three nodes and stores on one
  machine's disk): 300 batches of 1,215,900 bytes on each of three nodes are 1,217,154
  bytes in the archive, in one chunk: 1.001 of one copy (the old shape held three). A
  killed archiver's stream was taken over 5.7 s after the kill with `takeover_ms` 6000.
  A restore of 2,005 batches and 8.1 MB: 0.2 s a node, three at once, and 3.5 s until
  every node lists the tenants. Nothing larger was run.

Limits.
- **The archive is as old as its lag**, and after an archiver is lost, as old as the
  takeover: what was acknowledged in the last `takeover_ms` plus a pass before a cluster
  is lost may be in no chunk. A delete within that time is not in the archive either: the
  stream is back after a restore. So may what was acknowledged on the other nodes and
  not yet brought to the stream's archiver by repair: no node's lag shows it, the others'
  `icecore_under_replicated_batches` does (the scenarios wait for both).
- **One PUT a writer log with something new a pass**: with ten thousand live sessions and
  a pass every 5 s, two thousand PUTs a second. `interval_ms` is the knob (the recovery
  point grows with it); chunks of several logs in one object would not be per stream.
- **A chunk a log, a pass, is small, and none is merged**: a log appended to for an hour
  is 720 objects until its node trims them. A restore reads each.
- **A log's newest chunk lost, or all of a log's chunks, or its lowest**, is not missed
  by a restore: the log ends, is absent, or begins later, as after a trim.
- **A node's own streams are not archived** (`__floors`, `__positions`): a delete reaches
  the archive as the removal of the stream's chunks, and reader groups' positions are
  not restored.
- **A node that archives a stream holds what it archives.** If it holds bytes that no
  majority held (written while it was cut off), those are in the archive until the node
  replaces them and puts the log again; a cluster lost in between is restored with them.
- **Two archivers that held other bytes under one identity** (around a takeover) leave
  two chunks that disagree: the restore fails on it, and `--lossy` keeps the bytes read
  first and lists the others.
- **Which nodes are fresh is the store's clock's to say.** `takeover_ms` must be longer
  than a pass takes: a node with more to put than fits in it is taken for gone while it
  puts (its heartbeat is put once a pass).
  Limitation: a heartbeat between chunks if passes are that long.
- **A node looks at all a destination holds** when the fresh nodes change and once an
  hour: one listing of the destination a node.
- **Dedup ids are not restored**: an event sent again under a new batch identity within the
  dedup window after a restore is stored twice. A batch sent again is a duplicate.
- Not built: a restore at the size of a real cluster, on real machines and a real object
  store; a restore run on a schedule; `deploy/` rendering `object_store`; a restore to a point
  in time; the removal of a tenant's or a destination's objects when a tenant leaves it.

Rejected, with why.

| Considered | Why not |
|---|---|
| Each node mirrors its own log (the first design of this stage) | The store held a batch once per node that holds it. The owner's decision: one place, one copy |
| A chunk of a node's log between two LSNs, by one archiver per stream | LSNs are a node's own: another node cannot go on from them. Sequences of a writer log are the cluster's |
| A leader elected by the nodes to archive | A failure detector and a protocol, where the store's own clock and a heartbeat object do |
| Objects that hold several streams, one a node a pass | Fewer PUTs, but an object would hold two tenants' data, or a tenant's streams could not be removed alone |
| A tombstone object for a deleted stream | The stream's chunks removed say the same, and leave nothing to remove later |
| A tenant's destination as a url in the control plane | Credentials and urls in replicated, logged state. A name is resolved by each node's config |
| Falling back to the default destination when a tenant's is unknown | A tenant's data in another's store: the one thing the destinations are for |

### Deletes followed to every copy (stage 12b)

A delete is logical: from the moment a node applies its record the stream is never served
there again (Delete (private:crates/models/src/mesh_a.rs)). Its bytes are still in the node's segments, in spare files
that were segments, in the packs' store and in the archive. Stage 12b follows them there
within a bound that is configured and stated: `delete_within_ms`, a week by default. Modelled
first: `Followed` in `private:crates/models/src/deletes.rs` (the nodes, repair, the stores) and
`FollowedDisk` (where the bytes lie on one disk, and what the node's own
rules do to them meanwhile), a rule per switch and a config per rule that fails without it.

1. **The nodes' disks.** A node that applies a delete records what it dooms
   (`Store::set_floor`, `Inner::doom`): the log up to each deleted log's highest record
   (`Log::top`, kept in its summary for a log out of order, `LogSum::top`, summary format
   8), or, where that is not known, up to what it holds if its records are in the order it
   took them, else (a log copied forward or repaired before summaries kept its top: its
   trimmed records may lie past what it holds) to the log's end so far. The time is the
   delete record's own (its event's time, which `Node::delete_stream` sets), clamped to the
   node's clock, so a node that learns of the delete late, by repair after it was down,
   counts from when it was made (ByDeleteTime), and a fast clock where it was made does not
   postpone it (Clamp). A batch of a deleted log durable after the delete (reserved before
   it) is doomed from the delete's time (LateDeleteTime). What is doomed is a staircase of
   (LSN, time) steps in the checkpoint (`Checkpoint::doomed`), and so is the residue: since
   when the spare files, the active segment's tail and sealed segments' slack are to be
   scrubbed, for a file that was a segment holds what it held until a roll writes over it
   (Residue). A restart finds
   the floor in the summary and applies nothing again, so without the checkpoint the bytes
   would stay (Persist).
   - **Before the rewrite**, the node's own bounds may drop a doomed segment (its cap, its
     age limit): that drop removes the files rather than keep them as spares
     (RemoveDoomed), and drops the steps below the log's new floor; the residue stays.
   - **Once the oldest step or the residue is half the bound old**, the retention pass
     (`Node::follow_deletes`, `retain_segments`) scrubs the spares, the active segment's
     tail and the slack of every sealed segment the open found (`Log::slack`: a roll that
     crashed between its manifest and its cut, the open's own seal of a successor's
     predecessor, and segments sealed before cuts were made, with up to a group of old
     records past their ends; SlackCut) in place, and seals the active segment if it holds
     doomed bytes, in one job of the WAL (`Wal::scrub`: each such file is cut and grown
     again, so it reads as zeros and is a spare or a segment as before; the pool keeps its
     spares, and no roll waits for a zero-fill). A scrub that fails keeps the residue, said
     by the gauge, and the pass goes on with the node's own bounds, its checkpoint and its
     eviction (the next pass scrubs again): the disk does not fill for it. Then it rewrites the log past everything doomed: it copies forward what
     every stream retains in those segments (not only those with a retention of their own:
     nothing of them is the cap's to drop), drops them and removes their files, at most
     `DOOM_PASS_BYTES` (256 MiB) of copies a pass, each pass dropping what it copied, so a
     long rewrite goes on at the next passes and a crash costs one pass of it. A summary,
     an index or a record that does not read stops the rewrite before anything is dropped
     (Abort): what it copies is within retention, and none of it may go with its segment
     as the cap's drops let it. With less than twice the copies' bytes free on the volume
     the rewrite waits, said in the log and by the gauge, rather than fill the disk. No
     spare ready for the seal: it waits a pass (Seal). The removals sync the directory once
     for the lot; a file a crash or an error leaves is below every segment the manifest
     lists, and the next open removes it (and a seal's index not yet renamed into place,
     `seg-*.idx.tmp`). A sealed recycled segment is cut past its records and grown again
     too (`Log::roll`), synced. A scrubbed file is sparse until rolls write it again (the
     preallocator zero-fills its own spares): a roll into it allocates blocks as it writes,
     and a roll from a recycled file costs one sync more.
   - Half the bound, and everything doomed: one rewrite at most every half bound, however
     many deletes, and the other half for passes that fail, a node that is away, a full
     volume. A delete dooms only its own logs' range where the node knows it; a log copied
     forward is out of order (`Log::ooo`, which the reads go by: a copy is later in the log
     than batches after it in sequence), so its summary keeps its top: only one whose
     summary was written before format 8, and not indexed since, dooms the log to its end.
2. **The packs' store**: retired (U6); its removals with it. A tier stream's chunks are the
   archive's, below.
3. **The archive.** A deleted stream's chunks are removed at its archiver's next pass, by
   listing one prefix; a node that takes over, or starts, removes what was left by its first
   look at everything (Sweep; stage 12a). A deleted tenant's chunks go the same way, every
   log under its scope. A delete stays noted until the node has looked at everything since
   it started; the deletes a start notes again are counted from the start.
4. **The gauge and the alert.** `icecore_deleted_oldest_seconds{copy="disk"|"archive"}`
   is how long ago the oldest delete was made that each copy this node keeps may still hold
   bytes of (for the disk, the oldest step or the residue: a spare or a tail not scrubbed
   counts), `icecore_delete_within_seconds` the bound, and `IcecoreDeleteOverdue` fires on a
   copy past it (the design notes). Run in `features/delete.feature`: a
   delete while a node is down, gone from every file of every node and the archive within a
   bound of 20 s, and from the node that was down soon after it is back.
5. **The bound, as the models state it**: past `delete_within_ms` after a delete, nothing of
   the stream is in the archive, nor in any file of a node that is up;
   a node's time down since the delete is added to its bound, the longest of them to the
   stores' (the first node up archives, and learns of the delete by repair), and a pass to
   either for each crash, restart, failure of a store or of a read, seal with no spare and
   late batch, and for each `DOOM_PASS_BYTES` the rewrite copies past the first.
6. **What is left, and must be said with the bound**:
   - a node that does not come back (its disk holds the bytes until it is wiped), and one
     away for longer than its peers keep the delete's record, which never learns of it
     (the design notes);
   - a destination that does not answer; a tenant's old destination after it named another
     (removed there by hand); objects the store itself keeps (versioning, replication);
   - **a deleted tenant**: `tenant --delete` stops its keys and drops its class, and deletes
     none of its streams (above, "Deleting a tenant"): a leaving customer's bytes reach the
     bound only once each stream under `<id>/` is deleted (`icecore-node streams --prefix
     <id>/` names them). A delete of every stream under a prefix in one request is not built;
   - **deletes made before the upgrade to stage 12b** are not doomed: their floors are in
     the summaries, and nothing applies them again. Their bytes go with their segments, as
     before. The same holds for a node rolled back with its `streams.redb` rebuilt and
     upgraded again (`reapply_floors` applies only the floors a summary lacks);
   - the device's own blocks under a removed or cut file (encryption at rest is the
     volume's, the design notes, S2).
7. **Formats.** Both take format 8, after an earlier change's 7 (dropped ranges): a reader of format v
   reads every one below it, and each value is written as the oldest format that says it.
   The checkpoint is format 8 while anything is doomed or to be scrubbed, 4 byte for byte
   when nothing is; the releases before refuse 8, so a node cannot be rolled back while
   `icecore_deleted_oldest_seconds{copy="disk"}` reads more than 0 (Upgrading and rolling
   back, above). A stream's summary is format 8 while one of its logs is out of order with
   its top known (copied forward or repaired since the upgrade), 4 to 7 as before when none
   is; the releases before refuse 8, so a node that copies forward or repairs cannot be
   rolled back past this release without a rebuild of `streams.redb`.

Not built: a delete of every stream under a prefix in one request; a gauge read on a soak
to publish N days for the service (the default is a week, stated, not yet measured); the
summaries of dormant streams that a rewrite's segments name are read under the store's lock
as the cap's copies read them (a few hundred streams at a time, with the pass's relief).

Rejected, with why.

| Considered | Why not |
|---|---|
| Rewriting every segment older than the bound, deleted or not | The whole log written again each bound on a node that deletes nothing |
| Each deleted batch's LSN doomed exactly | A log's trimmed records are not indexed any more; a log that holds nothing says nowhere where it was |
| Counting the bound from when each node applied the delete | A node that learns of it by repair holds the bytes for the bound after that: up to its time away more (the Followed model, ByDeleteTime off) |
| Removing the spares that were segments before a rewrite | The pool empties and the next rolls zero-fill their segments with every append behind them; a scrub in place costs two truncations a file |
| Not marking a log copied forward out of order (`ooo`), for a tighter doom | Reads go by it: a copy is later in the log than batches after it in sequence |

## A/B collectors: removed

A standby collector that sent its events' 8-byte dedup hashes alone (a shadow, frame kind 15)
and in full only what the active collector missed was unusable and was removed in peer
protocol 4. A node refuses a frame of kind 15 with an error that names it (`Kind::HashOnly`), and
takes the connection's next frame as ever. Both collectors write in full; dedup drops the copies.

## Guarantees (and what is traded away)

What the mesh provides:

* An acknowledged batch with `copies = k` is fsynced on `k` nodes whose failure-domain
  labels differ. The ack says which nodes hold it.
* Per writer log, order equals sequence order. A writer log is dense from sequence 0
  within an epoch: a cursor reads it only as far as it goes on without a gap, and stops at
  a gap until it fills (a batch past it may be a lower one still on its way: batches reach
  nodes in any order, and nothing tells a gap the writer left from one not filled yet).
  Frontiers make a gap visible. A writer that leaves one has its later batches
  acknowledged and read by no cursor; the SDKs' producers never leave one (a batch
  whose outcome is unknown is sent again as it was, and after one refused the producer goes
  on in a new epoch from 0).
* Exact retries are idempotent on any node, so at-least-once from the client becomes
  exactly-once storage.
* A writer name is one producer at a time: a node takes no new batch of an epoch below the
  newest of its writer that it holds durable (a reader's cursor folds the older ones).
* **Known limit: two contents under one batch identity can lose an acknowledged
  batch.** A batch's identity is `(stream, writer, epoch, first_seq)`. Other bytes under it
  are a conflict, and a node that finds itself in the minority gives its bytes up for the
  majority's (`yield_to_majority`, by head count). When `copies` is not a majority of the
  stream's nodes, or a disk was lost, the majority can hold the bytes that were never
  acknowledged, so the acknowledged ones are given up. The SDKs' producers never send two
  contents under one identity: a retry is the same bytes, and after a refused batch or one
  whose outcome is unknown they go on in a new epoch. It takes a writer that breaks "one
  producer at a time": two producers given the same writer and epoch (`producer_at`,
  `writer(epoch=…)`, a reused `Idempotency-Key`), or an application that resumes at an
  `(epoch, seq)` it saved and sends other bytes for a batch whose outcome was unknown. Such an
  application must send the same bytes again for that batch, or start a new epoch.
* A batch that returned `Unknown` may still exist. The client retries the same
  bytes, and repair propagates whatever copies exist.
* Every one of a stream's nodes converges to the union of all its copies (anti-entropy).
  Given the same content, reads are deterministic.

What Iggy's VSR provides and the mesh deliberately does not:

* **One total order per partition across many producers.** In the mesh the only
  total order is per writer. A cross-writer order is derived from event time, which
  the source controls. Late events are possible, and a reader has to know when it is
  "complete enough". The `coverage`/frontier fields exist for that, but
  finalized watermarks are not implemented.
* **Linearizable consumer offsets and consumer groups.** Not implemented. The plan
  keeps a small consensus control plane for these, off the data path.
* **Reads that never go backwards across nodes.** A read from one node covers what
  that node has. After repair, all nodes agree. A reader that needs a particular
  receipt has to pass the ids it requires (planned; frontiers are already available).
  What a node has includes a batch not yet acknowledged; one under an identity a peer holds
  other bytes under is read by no one once the node learns of it, until a majority settles
  which bytes stand (`LocalNode::contest`, spec/README.md: `Replication`, `MC_contested`).
  It learns of it from a peer's Conflict answer, one round trip after it stored the bytes:
  until that answer arrives it serves them to any reader, a live subscriber included, and
  hides them only after. A read that must never see bytes that end up replaced would have to
  wait for the append's acknowledgement (read committed: not built, `MC_contested_committed`).

## Not implemented (POC limits)

* Storage is one segment log per node (`crates/storage`): segments, index files, a
  manifest, recovery, the node cap and each stream's own retention (the segment cleaner
  above). A compacted stream keeps each key's newest value in a snapshot; segments are not
  rewritten by key. The only cold tier is the object store of a class that says `tier`
  ("Tiered streams"); no other stream leaves a node's disk. For every other stream the
  off-site archive ("The off-site archive") is a copy for a restore, not a tier: nothing is
  read from it while the cluster runs.
* Placement ("A stream's nodes", "Changing the list of nodes"): a stream is on 3 nodes chosen
  by a hash, one per failure domain, and moves when an operator changes the list. There is no
  controller that changes it by itself (a dead node is not replaced), no rebalancing by load
  or size, and no rack/zone awareness beyond labels.
* Security: tokens are static config and cross the network in the clear (no TLS). A scoped
  token is confined to stream prefixes ("Tenants: scoped tokens"); there is no per-writer
  authorization within a stream, and no quota.
* A live feed of several streams (`Kind::SubscribeMany`) starts at now and has no position to resume from; a feed of one stream from a cursor (`Kind::Subscribe`) has both resume and failover ("A live feed from a cursor"). Repair pulls the full inventory after a restart
  (cursor 0), not Merkle ranges.
