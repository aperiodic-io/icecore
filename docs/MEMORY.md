# What a node's memory grows with

An audit of every structure and allocation in a node whose size depends on what clients, peers,
files on disk or the operator's config give it: what bounds it, and what happens at the bound.
It was made by reading the code (`crates/node/src`, `crates/cluster/src`, `crates/storage/src`), not the docs, and
each row that says "unbounded" or "weak" was then driven by a scenario of the memory suite
(`crates/cluster/tests/acceptance/features/memory.feature`, "The suite" below), which runs real
`icecore-node` processes under a cgroup limit.

How to read the last column:

- **evicted**: goes to disk and comes back when needed;
- **waits**: the sender is held back (TCP flow control, a semaphore);
- **refused**: the request fails, with an error or an answer the client retries;
- **weak**: there is a bound, but it is far above what a pod has, or it holds only at some moments;
- **unbounded**: nothing stops it.

## The table

### Streams and their batches (`store.rs`)

| Structure | Grows with | Bound | At the bound |
|---|---|---|---|
| Streams in RAM (`Inner::streams`, `logs`, `ix`): ~1.6 KB a stream, 512 B a writer log | streams appended to, read, subscribed to, listed by repair (`inventory`, `fetch_missing`) | `hot_streams_bytes` (256 MiB), `dormant_after_ms` | **evicted** (`Store::evict`: a summary in `streams.redb`) once over the budget: every 100 ms (`Node::relieve`), within a retention pass as it wakes streams (`relieve_in_pass`), and at the end of each pass. Before this audit: only at the end of a pass (`retention_interval_ms`, 10 s), so the budget did not hold in between, nor during a pass (finding 4) |
| Streams that cannot leave: one with a batch in RAM, or changed since the last checkpoint | streams written since the active segment began | `hot_streams_bytes`: over it, the node seals the active segment early so its batches are absorbed (`Node::relieve`, `Log::seal_active`), once the segment holds a 64th of `segment_size` (16 MiB at most) | **bounded**: the budget plus what a 64th of a segment can introduce; at 1,000 segments in the log nothing is sealed early and streams not in RAM are refused with the answer a client retries (finding 5) |
| A stream's writer logs: those that hold something are in RAM while the stream is | writers × epochs of one stream that still hold a batch (the SDK's epoch is its clock at start: one log per producer start) | the stream's cost counts them, but a stream leaves whole or not at all. About 0.8 KB of heap a log, 24 B more per sealed segment it has batches in; counted by `icecore_index_entries{kind="writer_log"}`. A log that holds nothing any more retires at the next checkpoint: a record of its own in `streams.redb` (about 40 B), read back when something names it (`Inner::restore`, `Retire` (`private:crates/models/src/store.rs`)) | **evicted** once it holds nothing; **bounded** per stream in logs that each hold a batch by `max_writer_logs_per_stream` (finding 8), as many from each node that accepts its writers. Before an earlier change: every log ever seen stayed (finding 16) |
| Batches in RAM (`Log::batches`, `Inner::order`, `StreamLog::order`): ~340 B each | batches of the active segment and of sealed ones not yet absorbed | `segment_size` / the smallest record (64 B header + key + batch): ~3 GB per 1 GiB segment of minimal batches | **evicted** at the next pass after the segment seals (`Store::absorb`) |
| Waiters of pending batches (`Inner::pending`) | concurrent duplicates of batches in flight | the appends in flight | dropped when the batch is durable |
| `dead`, `superseded`, `copied` LSN sets | replacements, duplicates logged twice, batches copied forward | until their segments are dropped | pruned by `trim` |
| Totals per absorbed segment (`Inner::segs`) | sealed segments | the manifest's ~1,336 segments | (the log fences past that) |
| A replay's kept runs (`Inner::ran`, during `Store::replay` only): a log's batches in one absorbed segment, ~40 B each | batches of the log that are not clear of what the replay met (a copy of a pass that died before its drop, a batch logged twice), each keeping its log's runs in the segments it overlaps | nothing but the log: at most the runs of the segments those batches' originals are in (a pass's: about the segments it was dropping) | **weak**, freed when the replay ends; `absorb` evicts a run whose segment it adds to |
| The checkpoint in flight (`begin_checkpoint`): every changed stream's summary, encoded, at once | streams changed since the last pass | nothing (~100 B a stream, transient) | **weak** |
| The event-time read (`Store::read`, `Control::Read`) | before: every event of the stream, decoded, sorted, then cut to `limit`. Now: `limit` events (10,000) and `READ_BYTES` (4 MiB) of them | `READ_BYTES`, `limit` | a shorter page (finding 1) |
| Reads by cursor, by id, repair's `FetchLog`, a feed's `tail` | the bytes asked for | `max_bytes` capped at 8 MiB, plus one batch | a shorter page |
| `frontiers(None)`, `live_start(None)`, `Status` | every writer log on the node, dormant ones included (a read of every summary) | nothing; `Status` and `/metrics` run `ADMIN_READS` (2) at once, on blocking threads, each holding its place to the end of its walk (a scrape cut short too) | `Status` **bounded**: it names the first `STATUS_LOGS` (4096) logs and says how many there are (`logs_total`), within a frame at the longest names (finding 7); the walk itself is still every log, in RAM for the length of the answer. `frontiers(None)` (startup, backup, the archive) **unbounded**. A flood of them waits for its own places, not the data reads' |
| `inventory` (repair's page) | 256 records a page (`INVENTORY_PAGE`); wakes each record's stream | the page; the woken streams by the first row | a next page |
| The cleaner's picks (`retain_segments`: `keep`, `class_streams`) | batches retained in the segments being dropped (24 B each), their streams' names | the segments' records | **weak** (a segment's worth) |
| The streams a retention pass wakes (to trim a class's streams, to pick and to copy what they retain) | streams with batches in the segments being dropped | `hot_streams_bytes`, an eighth over | **evicted** within the pass (`relieve_in_pass`). Before: all of them stayed until the pass ended |

### Requests, connections and feeds (`node.rs`, `rpc.rs`)

| Structure | Grows with | Bound | At the bound |
|---|---|---|---|
| A frame being read (`read_frame`) | the length it claims | `MAX_FRAME_BYTES` (16 MiB), checked before the buffer is reserved; reserved on the claim, resident only as bytes arrive | **refused** (the connection is closed) over the limit. Before authentication too: any client may hold 16 MiB for the 5 s the hello may take |
| Requests in flight | before: 4,096 a connection and 16,384 appends a node, counted in requests of up to 16 MiB each (64 GiB a connection). Now: `inflight_bytes` (256 MiB) of request bodies for clients, and as much for peers. A client's append is charged its compressed batches' raw lengths too (the node decompresses each once to refuse a block that does not read, `client_refuses`): before, a ~1 KiB block of zeros held 32 MiB on a charge of its frame | `inflight_bytes` | **waits**: the connection is not read until there is room (finding 2) |
| Connections | clients (a peer's connection gives its place back after its hello) | `max_conns` (16,384) | **refused**: past it a new connection is closed at once. Each costs its tasks, a 64 KiB read buffer, and at most one frame not yet admitted |
| A connection's answers and pushes queued for its socket | before: 4,096 frames of up to 16 MiB. Now: `CONN_OUT_BYTES` (64 MiB) | `CONN_OUT_BYTES`; `write_timeout_ms` (5 min) | **waits**: a handler or a feed holds nothing while it waits its turn (finding 3). A client that takes none of it for `write_timeout_ms` is dropped, and gives it all back |
| Live feeds | `MAX_FEEDS_PER_CONN` (1,024) a connection | the constant | **refused** (`Kind::Error`) |
| A live feed's read ahead (`many_feed`: a `tail` of ~1 MiB plus a batch; `cursor_feed`: a chunk) | before: every feed held one, whether its connection was read or not (1 GiB a connection). Now: read only once the connection has room for it | `CONN_OUT_BYTES` a connection | **waits** (finding 3) |
| A live feed's `next` (the sequence due per log) | the logs of its streams (there is no feed of every stream: refused since `PEER_PROTOCOL` 6) | nothing | **weak**: per member, its stream's logs |
| A live feed's `held` (batches that landed before their predecessor) | batches past a gap in a writer log, until the gap is filled. Before: the batches, whole, in every feed of the stream. Now: their sequences (16 B each); the batches are read from the log as they are sent | `max_held_batches_per_feed` (65,536) | **bounded**: 16 B a batch past a gap, per feed of several streams, up to the cap; past it the feed ends (finding 9) |
| A live feed's task after its connection closed | feeds of streams that get no more batches: the task ends when it next has something to send | nothing | **unbounded** in closed connections' idle feeds (a task and its `next` each). an earlier change ends them with the connection (`feeding`) |
| An append's remaining copies after its ack (`append_timed`'s task) | appends acknowledged at `copies` while a peer is slow, each held for its peer deadline (`rpc_timeout_ms` and its bytes at 4 MB/s, `rpc::deadline`) | `inflight_bytes` (`Node::tail`). Before: time, not bytes, so a batch's bytes held grew as its size squared | **waits**: with no room, an append is acknowledged once its copies end, as without the early ack |
| A peer's link (`RpcClient`: 4,096 frames queued, `pending`) | replicates in flight to it | the requests in flight | waits |
| The WAL's queue (`wal.rs`, an unbounded channel) | batches submitted and not yet written | the requests in flight (above): each queued batch is a request whose body `inflight_bytes` holds until its ack | by admission, in bytes. A count here would refuse a batch already admitted, maybe with its dedup ids claimed, which fences the node (`begin_local`), and could fail one batch of a writer log and not the next (an earlier change's review; `a_stalled_disk_queues_every_admitted_batch`) |
| The log's group buffer | the largest group | `MAX_GROUP` (32 MiB) | refused (`Error::Invalid`) |
| `/metrics` connections (`serve_http`) | connections that never finish their request | `METRICS_CONNS` (64), each 8 KiB for at most `METRICS_WAIT` (5 s) | **refused** past the bound; let go after the wait |

### What the node keeps besides the log

| Structure | Grows with | Bound | At the bound |
|---|---|---|---|
| Dedup ids (`dedup::Streams`) | ids per stream within the window, and streams with any (~200 B a stream with one id) | `dedup_max_entries` per stream (8,000,000: ~224 MB for one stream); `dedup_max_total_entries` across them (the memory plan's eighth of the limit, or 32,000,000 without one); `dedup_window_ms` (unset by default: dedup off, no ids) | the stream's window shortens: at the next batch, the oldest quarter of the seconds of ids it holds goes (before: a quarter of the time from the window's start, so a burst of seconds in a window of minutes stepped through empty seconds, a walk of every id each, about 20 batches before any went: features/dedup.feature), counted in `icecore_dedup_capped_ids_total{dropped="window"}` and named in the log once a minute (before: not counted); past the total, every stream's (`Streams::capped`), and once only the current second's are left the largest streams' indexes go whole, down to three quarters of the total: the total holds after every batch, and dedup ids are best effort within that second (`icecore_dedup_capped_ids_total{dropped="second"}`, a warning a minute). Before: the current second's were kept whatever the total, and a release node took 3.5 to 4.9 million ids past a total of 1.2 million (features/memory.feature, "Dedup ids on many streams"). One stream's own cap is still soft within a second, under the total. Before: **unbounded** across streams (streams × ids within the window): 4,000 streams of 2,000 ids took a node past 256 MiB |
| Compacted streams (`Node::compact`): every key's newest value, in RAM | keys × value size of each stream the config names `compacted` | `compacted_stream_bytes_max` (64 MiB) | **bounded** in keys and values: an operator's choice per node, for each compacted stream (finding 10). A value pins the batch it came in (up to 32 MiB decompressed). The snapshot is encoded whole, in RAM, every retention pass (twice the map, transient). `Control::Latest` answers with all of it in one frame, or past one frame says to read the stream from a consumer (finding 10) |
| Reader positions (`__positions`, a compacted stream) | (group, stream) pairs; each at most `MAX_POSITION_BYTES` (1 MiB) | a stream's age limit expires its positions; none without one | **unbounded** in groups for the cluster's tokens; for a tenant's keys, at most its class's `position_groups_max` when set, up to those in flight on other nodes (finding 11) |
| Metrics (`trimmed`, `forced`, `traffic`) | the config's stream keys and tokens | the config | bounded |
| `/metrics` text | positions on streams no class covers | nothing | one series per group and stream |
| Repair as the follower | a page of frontiers, then `FetchLog` 4 MiB (plus a batch) at a time | the page | what it stores is the first table's rows |
| The Core uploader (`object_store`, `tier::Uploader`): the logs appended to since its last pass (`Dirty`: ~100 B a log, its name and two numbers), the streams deleted since (one name each), the packs compaction put again until `compact_grace_ms` passes (a path each). What the store holds of each log, its chunks and its packs, is the `REMOTE` table in `streams.redb`, not a map in RAM (O5) | logs appended to within a pass's interval (`interval_ms`, 5 s), and while the store does not answer, every log appended to since it last did | nothing | **unbounded** while the store is away (a log once, however many batches): as the archive's own `dirty`. A pass holds its pending packs (`PACK_BYTES`, 8 MiB a scope), and a compaction or a look at everything holds the indexes of the packs it judges, transient: the packs of the logs it marked, or every pack of the store at the look (hourly, and at the first pass after a start) |
| The Enterprise archive (`object_store` in a cluster, `archive::Dest`, U5): per destination the heartbeats seen (a node each), the parts of the control plane's state last put, per log looked at since the start where nothing below is unaccounted for (`since`, ~100 B a log), the dedup ids of streams with a window (`Ids`, the row above's bound), the scopes of nodes gone at the last look (a name each), the packs compaction put again until `compact_grace_ms` (a path each), and the tier logs another node puts that `REMOTE` does not reach yet (`tier`, a log each). What the store holds of each log, its chunks and packs, is `REMOTE` and `PACK_NAMES`, as the row above: no map of every chunk or pack index between passes (O5; before U5 `Pass::logs` and `Pass::packs` held every chunk of the destination) | logs this node looked at since it started (`since`); logs appended to within a pass and unconfirmed (`tier`) | nothing (`since`: the node's logs) | `since` grows with the node's logs; a look at everything holds every pack's index of the destination, transient (hourly, at a start and at each takeover); a pass its pending packs (`PACK_BYTES`) and the indexes of the packs a tomb marked, transient. 50k quiet streams: `crates/cluster/src/node/tests.rs`, `model_archive::model_tiered::quiet_streams` (release, one node, 50k streams, a batch each a round: 443 packs a round in 1.6-2.1 s, RSS 106 MB to 284 MB over 3 rounds, the node's own stores growing with 33 MB of chunks; a quiet pass then puts 0 packs and RSS moves 4 KiB) |

### Storage (`crates/storage`, `summary.rs`)

| Structure | Grows with | Bound | At the bound |
|---|---|---|---|
| The active segment's index (`Vec<IdxEntry>`: 64 B plus the key per record) | records in the active segment | `segment_size` / the smallest record | sealed: written to `seg-<id>.idx` (a transient of ~100 B a record at the seal) |
| Per sealed segment: its key table (8 B per distinct key) and two file handles | writer logs × segments | nothing | **weak**: 8 B × logs in the segment × segments |
| The tail cache | recent payloads | `tail_cache_bytes` (64 MiB), counting payloads only (not ~90 B and the key per record) | oldest dropped |
| The summaries' cache (redb) | summaries read and written | `summary_cache_bytes` (64 MiB) | redb's own eviction |
| A read of a record (`Reader::read_disk`, `Reader::read_payload_many`) | the length the index file states | its header and key up to `MAX_RECORD`, and `offset + len` without overflow, checked for every entry read from an index file (`Seg::check_span`, `props_bounds`) | **refused** (`Error::Corrupt`) before allocating (finding 12, fixed) |
| A log's records in one segment (`Reader::by_key`) | batches of one writer log in a segment (40 B each, plus the key) | the segment | **weak** |
| The open: each sealed index file read whole, one at a time; a 32 MiB window over the active segment | records per segment | the segment | **weak** |
| The dedup window's rebuild at the open (`LocalNode::open_with`), only with `dedup_window_ms` set: each record within it wakes its stream (`Store::retains`), and a stream with ids gets an index | streams logged within the window | `hot_streams_bytes`, an eighth over, as a pass (`relieve_in_pass`), the current record's stream kept; an index only for ids, as `begin_local` | **evicted**. Before: every stream of the window stayed in RAM, each with an index: 1,000,000 streams ran in 262 MiB and the restart needed 2,868. Before an earlier change: a stream over the budget on its own was woken and evicted again by each of its records, and a restart of one stream of 300,000 writer logs did not finish in an hour |
| A checkpoint's write (`Db::commit`) | changed streams, all in one transaction | nothing | **weak** |

### Decoders

| Decoder | What it allocates | Bound |
|---|---|---|
| `read_frame` | the frame | `MAX_FRAME_BYTES`, before reserving (`rpc::props`, and a Kani proof of the length check) |
| `Batch::parse` | two names | `MAX_BATCH_BYTES`, `MAX_NAME`, `MAX_EVENTS_PER_BATCH`, `MAX_KEY`; every event is walked against the bytes present (`proto::props`) |
| A compressed batch (`walk`) | the decompressed block, on the size the batch states | 4 × `MAX_BATCH_BYTES` (32 MiB), stated by ~60 bytes: transient, per batch decoded. A client's append on its way in is charged it against `inflight_bytes` first (`decompressed_bytes`); the Community node's glibc malloc unmaps it when freed (`large_blocks_back_at_once`: left to raise its mmap threshold, each worker thread's arena kept one) |
| `Control` and friends (JSON) | vectors as long as the frame holds | `MAX_FRAME_BYTES` |
| Summaries, the checkpoint, snapshots, floors | as they read | the value's bytes: nothing is allocated on a claimed count (`summary::props`, `node::props`) |
| `record::decode` | nothing (borrows) | `MAX_RECORD`, `MAX_KEY` (Kani: `decode_is_total_and_bounded`) |

### Relayed feeds and the hand-off

| Structure | Grows with | Bound | At the bound |
|---|---|---|---|
| A relayed feed (`relay_feed`): one link a client connection and stream's node (`relay_link`), carrying all its feeds of that node's streams; a frame of theirs takes room in the client connection's `CONN_OUT_BYTES` before its body is read (`RpcClient::feed_admitted`), and holds it until written | client feeds of streams the node does not hold | `CONN_OUT_BYTES` a client connection here, and a connection's `CONN_OUT_BYTES` at each node it relays from | **waits**: the link is not read until the client's connection has room. Before: a dialed connection a feed, its four frames read ahead outside the client's room, and a connection's room each at the stream's node: 256 feeds of one client connection that read nothing killed that node at 384 MiB (features/memory.feature, "Readers that open feeds through a node that does not store the stream") |
| A relayed feed of several streams (`relay_many`): a dialed connection (a pipe) per member's node per feed | client feeds of several streams | its frames, as a relayed feed's, within the client connection's `CONN_OUT_BYTES` here; at each member's node, a connection's `CONN_OUT_BYTES` a pipe | **weak** at the members' nodes: a connection's room per feed of a client connection (up to `MAX_FEEDS_PER_CONN`). A pipe ends its feed by closing (MultiRelay's `end_on_peer_end`), so pipes cannot share a link as `relay_feed`'s do without a frame that ends one feed |
| A forwarded append (`forward`) | appends for streams held elsewhere | the connection's requests in flight; it does not pass `inflight` | by admission (`inflight_bytes` covers it: the body is admitted before it is forwarded) |
| The streams being handed off (`Node::leaving`) | streams the new list places elsewhere | nothing | **unbounded** in streams (names only) |
| The scan after a list changes (`hand_off`): `frontiers(None)` | every writer log on the node | nothing | **unbounded**, as `Status` is |
| The hand-off's pages (`HAND_OFF_PAGE`) | 4,096 batch ids a page | the constant | a next page |
| `Control::Lacks { batches }` | the ids in one request | the frame (about a million) | by the frame |

## The memory plan

A node under a cgroup memory limit (a pod's, `systemd`'s) reads it at its start (its own
cgroup's or the lowest above it: v2 `memory.max`, v1 `memory.limit_in_bytes`; `gate::cgroup_limit`)
and takes each budget the config leaves unset as a part of it, never more than its fixed
default (the plan shrinks budgets to fit a small limit; it does not grow them past what is
measured under a large one):

| Budget | Part of the limit | Without a limit |
|---|---|---|
| `tail_cache_bytes` | a sixteenth | 64 MiB |
| `inflight_bytes` (clients', as much for peers, and as much for copies after an ack) | a sixteenth each | 256 MiB each |
| `dedup_max_total_entries` (~28 bytes an id) | an eighth | 32,000,000 ids |
| `memory_reserve_bytes` (the write gate's memory half) | a tenth | none |

The rest (`hot_streams_bytes`, `summary_cache_bytes`, `CONN_OUT_BYTES`) keeps its fixed default.
The start logs what the budgets come to (`memory plan: limit ... MiB; ...`), and warns when they
add up to more than the limit: a config that sets them by hand past it. The write gate's memory
half (docs/ARCHITECTURE.md, "The write gate") refuses clients' appends while the limit less what
the node holds resident is under its reserve, so a node near its limit refuses new writes, with
the answer a client retries, rather than be killed by the kernel with them in flight.

## Findings

Each was reproduced by a scenario before it was fixed; "The suite" has the numbers.

1. **One event-time read killed the node.** `Control::Read` decoded every event of the stream,
   sorted them and then cut to `limit`. A read of a 600 MiB stream by a token that may only read
   took the node past a 256 MiB limit. *Fixed*: the read keeps the `limit` first events, and at
   most `READ_BYTES` of them, as it goes.
2. **Appends in flight were counted, not weighed.** 16,384 appends a node and 4,096 requests a
   connection, each up to 16 MiB. 16 connections sending 8 MiB batches killed a node limited to
   512 MiB. *Fixed*: `inflight_bytes`.
3. **A reader that stops reading held its feeds' read-ahead and 4,096 answers.** Two connections
   of 1,024 feeds each killed a node limited to 512 MiB. *Fixed*: `CONN_OUT_BYTES`.
4. **`hot_streams_bytes` held only every `retention_interval_ms`.** 300,000 streams written in
   under a pass took a node with a 16 MiB budget to 908 MiB; so do reads of dormant streams
   in random order, and repair's pages. *Fixed* for streams that can leave: `Store::relieve`.
5. **Streams of the active segment cannot leave** (not fixed: a choice for the owner, below).
6. **A node of many writer logs cannot answer `Status`.** The harness, the CLI and anything
   else that asks gets no answer past ~150k logs: the answer is over the frame limit, and the
   client drops the connection.
7. **`Status` and `frontiers(None)` build a list of every writer log**
   on the node, dormant ones included. *Fixed for `Status`* (peer protocol 10): it names the
   first 4096 logs and says how many there are, so it fits a frame
   (`features/dormant.feature`); `frontiers(None)`'s other callers still walk every log.
8. **One stream of many writer logs** is in RAM whole or not at all. *Fixed for logs that hold
   nothing*: they retire to records on disk; a stream of many writers that each
   still hold a batch is still in RAM whole. *Bounded* by `max_writer_logs_per_stream`
   (default 1,000,000): a client's append that would open one more log in its stream on the
   node accepting it is refused (`Rejected`, logged); a log the stream holds, a retry, a
   peer's copy and repair are never refused, so nothing acknowledged is dropped. Each node
   counts what it accepts, so a node may hold up to the cap from each node a stream's
   writers append through (`features/writer-logs.feature`).
9. **A gap in a writer log** made every live feed of its stream hold what followed, whole:
   8 writers that wrote 240 MB behind gaps and 4 feeds took a node to 987 MiB. *Fixed*: a feed
   holds the sequences and reads the batches from the log as it sends them. *Bounded*: a feed
   of several streams holds at most `max_held_batches_per_feed` (default 65,536, 1 MiB of
   sequences); past it the feed ends, saying why, and the node logs it (a feed of one stream
   reads each log in sequence from the store and holds none).
10. **A compacted stream's keys** are all in RAM, by design; its snapshot and `Latest` double it.
    *Bounded* by `compacted_stream_bytes_max` (default 64 MiB of keys and values: about
    140 MiB a stream at its peak, the map with about 100 B more a key and the snapshot's 64 MiB
    beside it in a pass): a client's put that would grow the map past it is refused (`Rejected`,
    logged); a put that does not grow it, a retry, a peer's copy and repair never are, so a map
    already past it still serves and only shrinks or holds. `Latest` past one frame (about
    4 MiB of keys and values, JSON) says to read the stream from a consumer, before it builds an
    answer (`features/compacted-cap.feature`). A value pins the batch it came in, which the cap
    does not count.
11. **Reader groups** are unbounded for streams without an age limit. *Bounded for tenants*
    (Enterprise, `tenants`): a tenant's class may set `position_groups_max`, the reader groups its
    keys commit under across its streams; a node refuses a commit of a tenant's key that would
    start one more, saying so, and its groups commit on. Each node counts its own positions,
    so commits of new groups in flight together on different nodes can pass the quota by as
    many as are in flight. None by default (no limit), as a tenant's other quotas; the cluster's
    own tokens are not held to it (`features/control.feature`).
12. **A damaged index entry** can ask `Reader::read` for 4 GiB.

13. **A first frame could be any frame.** Before its hello a connection could send (and the
    node hold, for the 5 s a hello may take) a frame of 16 MiB: 100 connections without a
    token took a node to 1,486 MiB. *Fixed*: `MAX_HELLO_BYTES` (64 KiB).
14. **A retention pass woke every stream it touched and kept them until it ended**: the
    cleaner copying forward for 200,000 streams of a class took two nodes with a 16 MiB budget
    from 400 to 830 MiB. *Fixed*: `relieve_in_pass`.
15. **Resident memory is not the heap.** glibc keeps an arena per thread and does not give
    freed memory back to the kernel: after streams leave RAM the heap is small again
    (`tests/dormant_memory.rs` measures it) but the process stays at its high-water mark, and
    memory freed by another thread than the one that allocated it (the WAL thread, the
    runtime's) is not reused across arenas. Writing 300,000 streams peaked at 398 MiB; with
    `MALLOC_ARENA_MAX=1` in the node's environment, 253 MiB. *Not changed here* (it may cost
    throughput: the benches should say): a line in the image's environment for the owner to
    decide.

16. **A capped log under producers that restart grows by its writer logs, and by nothing else
    in the index** ("A log at its cap", below). *Fixed*: the room a log kept for
    ranges it no longer has, and then (`Retire` (`private:crates/models/src/store.rs`)) the writer logs that hold
    nothing: they retire to records on disk at the checkpoint, so the logs in RAM are those
    of the last few starts, whatever the history.

17. **A peer serving a replaced node's full repair held every stream in RAM** ("A
    replaced node pulls everything", 896 / 902 / 439 MiB against 768). Its inventory and each
    FetchLog (the stream's expiry, then its log) woke every stream they named, and the
    retention pass meanwhile vacated every stream the cleaner had copied in one call (gdb: 200,000
    hot in `Store::vacate_runs`). *Fixed*: repair reads a dormant stream from its summary
    (`Store::asleep`), and the pass vacates them 256 at a time, relieving RAM between:
    487 / 436 / 361 MiB.

18. **The allocator.** glibc keeps what it frees in step: at 50,000 streams the per-stream vectors
    a retention pass grows together (`Inner::absorb`) double at once, and each step frees blocks
    it does not give back (finding 15). `icecore-node` uses mimalloc (the `mimalloc` feature of
    `icecore-cluster`, on by default). On the many-streams benchmark at
    50,000 streams (three nodes on one 4-vCPU VM, 60 rounds), a node's anonymous memory peaked at
    823-838 MiB against 956-1,034 with glibc, and ended at 774-787 against 971-1,017. Its cost:
    a small node starts higher (the suite's small scenarios peak 8-33 MiB above glibc's, within
    their bounds), and one `@stress` scenario (dedup ids on many streams) peaks at 975 MiB
    against 734 (bound 1,536). A build without the feature uses glibc.
    **The purge delay.** mimalloc keeps the pages it frees for its purge delay (1 s in this
    build) before it gives them back. Under a memory cgroup the kernel takes them sooner, but a
    node without one keeps them, and its peak climbs: after an earlier change, CI (no cgroup, debug build)
    peaked at 120-133 MiB in "Many streams of one batch" against 82-84 with glibc, and failed
    its 128 MiB bound (an earlier change reverted it). `icecore-node` sets the delay to 0 at its start
    (`purge_at_once`); without a cgroup its peaks are then below glibc's in every non-stress
    scenario (60-62, 50-52, 88-91, 161, 98-99, 47 MiB against 70-73, 63-66, 100, 164, 110-131,
    49 on a 4-vCPU VM).
    **Transparent huge pages, an open option.** mimalloc is built without them (`no_thp`): on a
    kernel with THP `always`, with them it took "Many streams of one batch" to 130 MiB, over its
    128 MiB bound (glibc: 64), and every scenario 16-42 MiB higher. With them it also gave
    10-24% more appends/s at 50,000 streams (8.6-9.5k against 7.7-7.9k), which without them
    is within noise. THP for throughput at the cost of the memory bounds is a choice left
    open; it would need the bounds, or the scenarios' limits, raised.

Findings 6, 7, 8, 10, 11, 12 and 15 are not fixed here: each is measured by the suite at a size
the node survives, and listed in the pull request with what a fix would be.

## The suite

`crates/cluster/tests/acceptance/features/memory.feature` (steps in `tests/acceptance/memory.rs`).
Each scenario starts real `icecore-node` processes in a memory cgroup of their own (v2
`memory.max`, or v1 `memory.limit_in_bytes`; no swap), so a node that outgrows its limit is
killed by the kernel, and ends with one check: no node was killed or exited, every node still
answers, and no node's peak resident memory (`VmHWM`, the kernel's high-water mark, kept across
a scenario's restarts) passed the stated bound. Limit and bound are two things: the cgroup
counts the page cache too, the bound is the process's own memory.

- Every pull request runs the scenarios not tagged `@stress` (about 30 s; without root there is no
  cgroup, and they check the peak alone).
- `nightly.yml`, dispatched by hand, runs all of them as root, release build, with
  `ICECORE_MEMORY_CGROUP=require`.

Run on a 4-vCPU, 15 GiB VM (Linux 6.18, cgroup v1 memory controller, release build), limit
enforced in every row. "Before" is the same scenario (or the smaller one named) on the node
before this change.

| Scenario | Limit | Bound | Before | Now |
|---|---:|---:|---|---|
| 20,000 streams of one batch, 5,000 read back in random order, no retention pass | 256 MiB | 128 | (budget held only by a pass) | passed, 58 MiB |
| An event-time read of a 200 MiB stream | 128 | 96 | **killed** (600 MiB stream, limit 256) | passed, 45 |
| 8 connections × 12 batches of 8,000 KiB in flight, `inflight_bytes` 32 MiB | 384 | 288 | **killed** (16 × 64, limit 512) | passed, 207 |
| 2 connections × 1,024 feeds of a 100 MiB stream, never read | 384 | 256 | **killed** (limit 512) | passed, 148 |
| Frames claiming 4 GiB; 100 first frames of 15 MiB; a read of everything; a cursor, a fetch and a position of 100,000 entries | 256 | 160 | 1,486 MiB (the first frames alone) | passed, 109; the position refused |
| A 4 MiB cap turned over ten times by 4 writers that start 30 times each (240 writer logs), one stream kept through the cap by the cleaner | 256 | 96 | (no count of the index) | passed, 32; 240 writer logs, 102 entries for the segments kept |
| `@stress` 1,000,000 streams of one batch, 200,000 read in random order, a restart | 1,024 | 640 | 908 MiB at 300,000 streams | passed, 452; 577 after the restart. Since then: 274 MiB, then killed restarting (2,868 MiB without a limit); passed, 275 with the restart |
| `@stress` one stream of 300,000 writer logs, hostile reads of it, `Status`, a restart | 2,048 | 1,024 | 674 | passed, 691 (not a bound: finding 8) |
| `@stress` 8 writers appending 3,000 batches each in reverse order, 4 live feeds | 256 | 192 | 987 MiB | passed, 72 |
| `@stress` 16 connections × 64 batches of 8,000 KiB (8 GiB in flight), `inflight_bytes` 64 MiB | 512 | 448 | **killed** | passed, 387 |
| `@stress` 8 connections × 1,024 feeds of a 300 MiB stream, never read | 1,024 | 768 | **killed** at 2 connections (limit 512) | passed, 499 |
| `@stress` dedup ids on 100,000 streams, a compacted stream of 500,000 keys and its `Latest`, 100,000 reader groups, a restart | 2,048 | 1,536 | 808 | passed, 913 (not bounds: findings 10, 11) |
| `@stress` 3 nodes, 200,000 streams of a class and a 400 MiB stream under a 256 MiB cap: the cleaner copies forward, a node is replaced by an empty one and pulls everything, a node restarts | 1,024 | 768 | 837, 817, 400 | passed: 434, 514, 436 |
| `@stress` 2,000 connections claiming 4 GiB frames, 2,000 sending 15 MiB first frames | 256 | 128 | 1,486 MiB at 100 | passed, 9 |

What the bounds are made of: about 20 MiB for an idle node; `hot_streams_bytes` and the
streams of the active segment (~1.9 KB each); `tail_cache_bytes` and `summary_cache_bytes`;
`inflight_bytes` and one frame being read per connection (16 MiB at most), the WAL's group
(16 MiB) and the log's buffer (32 MiB); `CONN_OUT_BYTES` (64 MiB) per connection that does
not read; and what glibc keeps (finding 15).

Not run, and why:

- **A slow disk.** The storage failpoints are not reachable from a node's config file (they
  are a field tests set in process), and a throttled block device was not set up. Appends in
  flight were instead made to queue by sending more than the disk takes (8 GiB at once): the
  queue is what `inflight_bytes` bounds, whatever makes it long.
- **Tens of millions of streams**, and retention of the 74 GiB a market-data deployment keeps: the
  largest run is a million streams and a few GiB of log.
- **Relayed feeds and the hand-off** (an earlier change to an earlier change): read, not run.
- **A cgroup v2 host**: the suite's v2 path (`memory.max`, `memory.events`) is what the nightly
  job on GitHub's runners uses; it was written against the kernel's documentation and has not
  run yet.

## A log at its cap (finding 16)

On staging a node's anonymous memory rose 13 to 15 MiB an hour for 22 hours after its log had
reached the node cap (74 segments of 1 GiB, one dropped every 3 to 4 minutes, the cleaner
copying 1.2 MiB/s forward), also while ingest fell. The suspects were the index's entries per
sealed segment (a writer log's ranges, a stream's totals), thought to outlive their segment
under the copies, and the allocator. This is what was measured here, at a small scale, and it
does not explain the staging rate: see "What it explains" before reading it as the cause.

**How.** `tests/capped_memory.rs`: a node (and three of them over TCP, with a reader, its
position and repair) with a counting allocator in the test binary, small segments and a cap of
8 to 64 of them, fast streams the cap drops and slow ones the cleaner copies forward at every
pass, and writers replaced by new epochs every few passes. It counts the live heap, resident
memory and the index's entries (`Store::index_stats`) as it goes. The soaks below are its
knobs (`ICECORE_SOAK_*`), release build, 4 threads.

**What the counts say** (1,500 passes, 7M appends, no writer replaced): the heap is flat to
within 20 KB (3.41 MB at pass 250 and at pass 1,500) and so is every count. With writers
replaced every 3 passes (480 passes, 18M appends, 170,000 to 188,000 retained batches):

| | pass 80 | pass 480 |
|---|---:|---:|
| writer logs | 648 | 3,840 |
| a log's ranges per sealed segment (`Cold`) | 266 | 269 |
| a stream's totals per sealed segment (`ColdStream`) | 39 | 39 |
| LSNs never served again (`dead`, `superseded`, `copied`) | 0 | 0 |
| batches in RAM (the active segment's, the copies in it) | 13,539 | 6,593 |

So the ranges and totals per segment do go with their segment (`Inner::drop_segment`,
`Store::vacate`), through the copies too, and `store::model_index` now checks that after every
step against a reference. The other long-lived maps were read for the same pattern and hold:
`dead` is cut at every drop, `superseded` and `copied` as the log's durable point passes them,
`segs` with its segment, `boots` at 64, `watchers` with a stream's last feed, `under` when a
peer confirms or the node drops the batch, the positions with their stream's age limit, the
dedup ids by their window. What grows is the writer logs, one per stream for each start of a
producer, as the first table says (finding 8).

**What a writer log costs.** 830 to 970 B of heap once it holds nothing (its names twice, in
the log and in the index of logs by name; its frontier; its share of two hash maps), on each
node that holds the stream; 845 B in the three-node run, the reader's feed and position
included. On top of that it kept the room of the ranges it once had: 24 B a segment, rounded
up to a power of two, so 1,501 B a log whose batches lay in 32 segments, and about 3 KB more
at staging's 74. *Fixed* (`Log::uncold`): 755 B in the same run. While a log still has
batches it also costs 24 B (its range) and 8 B (the segment's key table) per sealed segment
they are in: bounded by the logs that still retain something.

**The allocator** (finding 15 again). Resident memory rose by more than the heap did in the
run with writers replaced, and by nothing without them:

| Run (480 passes, 18M appends) | Resident at pass 80 | at pass 480 |
|---|---:|---:|
| no writer replaced | 43 MiB | 47 (46 from pass 160 on) |
| writers replaced (3,192 logs begun, about 3 MB of heap) | 41 | 52 |
| the same, `MALLOC_ARENA_MAX=1` | 25 | 30 |
| the same, `MALLOC_ARENA_MAX=2` | 29 | 33 |
| the same, `malloc_trim(0)` after every pass (2.3 ms each) | 39 | 43 |

A writer log is four small allocations that stay, made between the batch entries of the active
segment, which are freed when it seals: 3 MB of them held 11 MiB resident with glibc's default
arenas, 5 MiB with one arena, 4 MiB with two, and the whole process was 52, 30 and 33 MiB. So
`MALLOC_ARENA_MAX=1` (or 2) in the node's environment is still the recommendation, as in
finding 15, and still the owner's to decide: these runs are not a throughput benchmark (one
process, 4 writers, a machine shared with other work), and the benches should say what it
costs before it goes in the image. `malloc_trim` after a pass left more resident (43 MiB) and
holds each arena's lock while it walks it: not added. Another allocator was not tried: that is
a dependency, to be benchmarked against these two first.

**What it explains of staging, and what it does not.** At 70 producer pods restarting about
every 3 hours (3.6 starts an hour) and one writer log per stream a start, a node of 29 streams
gains about 105 writer logs an hour: 0.25 to 0.4 MiB an hour of heap before this change (0.8 KB
and the room of 50 to 74 segments' ranges each), about 0.09 MiB after it; times the 3.5 the
default arenas made of it here, up to 1.4 MiB an hour before and about 0.3 after. That is a
tenth of the 13 to 15 MiB an hour seen, at most. To be all of it a node would have to gain
1,200 to 4,000 writer logs an hour (with the allocator's factor and without), ten to forty
times what the restarts account for.

A second part is bounded and was not a leak: the batches of the active segment are in RAM,
the cleaner's copies in it included, until it is sealed and absorbed (150 B each as
`tests/memory.rs` measures them; 490 B by the first table's rows, the segment's index entry
and its key included). A node at its cap holds its retained batches in 74 segments, so about
`icecore_batches` / 74 of them are in RAM as a segment fills: 54,000 at the 4.0M batches the
issue starts from, 243,000 at the 18M it reached as streams retained more small batches
through the cap. That is 28 to 93 MB of the 280 MiB rise, more as the allocator holds it, and
it stops where `icecore_batches` does; `icecore_index_entries{kind="batch"}` is its count. It
does not explain memory rising while the batch count is flat.

The rest was not reproduced: no count and no heap grew in
any run without new writer logs, in one node or three. What was not run is staging's size
(1 GiB segments, 18M retained batches, 245 MiB of copies a pass) and its dedup ids, whose
freed tables the allocator may also keep. `icecore_index_entries{kind="writer_log"}` on
staging settles the first in a scrape: its slope times 1 KB (3 KB on the image before this
change) is what writer logs take. If that is not the creep, `process_resident_memory_bytes`
of one node restarted with `MALLOC_ARENA_MAX=1` against its peers settles the allocator.

**Why a writer log is not dropped, and what bounds it.** A log that holds nothing still
says where it ended (`trimmed`, its frontier). Without it a late retry of one of its batches
would be stored again as new (it is `Expired` today), and repair would fetch the log again
from a peer that still holds it, with new append times, and that peer from this node in turn
once it forgets: retention would not end. No floor the node has stands in for it: the log's
first LSN is this node's own, a stream's epoch floor covers every writer below it (a
producer that has not restarted has a lower epoch than one that has, and its log is live),
and a batch's time resolves nothing by the identity rule. So the frontier must be kept; it
need not be kept in RAM. *Built since* (`Retire` (`private:crates/models/src/store.rs`)): a writer log that
holds nothing leaves RAM at the checkpoint for a record of its own in the summaries'
transaction (`streams.redb`'s `retired` table, about 40 B), read back when a batch, a
frontier, a cursor or a list of the stream's logs names it; the summary says it has retired
logs (version 6). `tests/capped_memory.rs` now holds the logs in RAM to the last few starts'
and the heap to 23 B per log begun (755 B before); before it, a node of N streams grew by
about N KB for each start of a producer that writes them all.

## What to do when streams cannot leave RAM (finding 5): a choice

A stream stays in RAM while any batch of it is in RAM, and a batch stays until its segment is
sealed and absorbed. A node that takes one small batch for each of a million new streams
therefore holds a million streams (~1.9 KB each with their batch) whatever `hot_streams_bytes`
says, until the active segment fills. The options:

1. **Exceed the budget** (what the node does today, and after this change). Nothing
   acknowledged is at risk: an OOM kill loses no acknowledged batch, and the restart replays the
   active segment. But the restart puts the same streams back in RAM, so a node killed for this
   is killed again.
2. **Refuse appends that would bring a stream into RAM** while the streams that cannot leave are
   over the budget, with the answer a client retries (`Unknown`, no copy, as a token over its
   rate gets). Safe, but by itself it does not end: the segment fills only with appends, so the
   node would refuse new streams until existing ones fill it.
3. **Seal the active segment early**, so its batches are absorbed and its streams can leave at
   the next pass. The data moves to disk and nothing is refused. It needs two things from the
   storage layer that it does not have: a roll on request, and a sealed segment's file cut to
   what it holds (segments are preallocated at `segment_size`, so early seals would otherwise
   cost disk, and the manifest holds ~1,336 segments).

**Built: 3, with 2 as its backstop** (service plan, stage 10).

- Between passes, a node whose streams still cost more than `hot_streams_bytes` after every
  stream that can leave has left seals its active segment (`Wal::seal`, a roll on the WAL
  thread), absorbs it and puts the streams out. The sealed file is cut to what it holds, so an
  early seal costs no disk; a cut file is deleted when retention drops it, not recycled.
- A segment that holds less than a 64th of `segment_size` (and less than 16 MiB) is left: what
  so few bytes can introduce is the slack on the budget, and a log holds at most 64 times as
  many segments as it would.
- An early seal takes a spare segment, as every roll does, and waits for one (the next relief
  tries again): with none ready the roll would zero-fill a whole segment on the WAL thread,
  with every append behind it. Each early seal costs the preallocator one spare's zero-fill.
- The storage log's manifest holds 1,149 segments (57 bytes each of 64 KiB), and a roll past
  them fails. With 1,000 in the log, full or cut, the node seals none early; while it is then
  over the budget (`icecore_streams_crowded` is 1), an append to a stream that is not in RAM
  is answered `Unknown` with no copy, which a client retries, and appends to the streams in
  RAM go on. Once the node is under its budget (the segment filled, or retention dropped
  segments) it takes new streams again. A log whose cap is 1,000 segments or more of
  `segment_size` therefore gets no early seals: size segments so that it is not.

Checked by `node::props_memory::relief_seals_the_active_segment_so_that_its_streams_can_leave`
(400 new streams of one batch each against a budget of a tenth of them; it failed first with no
stream leaving), `::at_the_bound_of_early_seals_new_streams_wait_and_streams_in_ram_are_served`,
`::new_streams_are_taken_again_once_the_node_is_under_its_budget`,
`wal::model::an_early_seal_waits_for_a_spare_segment`,
the storage log's model test (the step `Seal`: cut files, retention over them, lost indexes,
reopens) and `features/dormant.feature`.

## What is and is not verified

See `spec/README.md`, "Memory bounds". In short: the rules of the code (a budget is held after
every step unless streams cannot leave; a meter never admits more than its limit; the event-time
read keeps no more than its budget; a frame over the limit is refused before it is reserved)
are property and model tests, and one Kani proof. What the allocator, the page cache and the
kernel do with those bytes is not a rule of the code: resident memory is measured by the suite.
