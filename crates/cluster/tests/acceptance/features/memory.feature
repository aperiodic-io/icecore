@memory
Feature: A node stays within its memory, whatever is asked of it
  Each scenario runs real nodes under a hard memory limit (a cgroup: past it the kernel kills
  the node) and says what the node is expected to do instead of growing: put what it holds on
  disk, make the sender wait, or refuse. It ends with the same check: no node was killed or
  exited, every node answers, and no node's resident memory peaked over the stated bound.
  docs/MEMORY.md has what each of these grows with and the sizes they were run at.

  @community
  Scenario: Many streams of one batch each leave RAM for disk and come back when read
    Expected: the streams' records are summaries on disk once their segment is sealed, a read
    brings one back, and the streams in RAM stay near `hot_streams_bytes` although no
    retention pass runs meanwhile.
    Given a 1-node cluster of nodes limited to 256 MiB of memory each, with 1 MiB segments and:
      | hot_streams_bytes     | 4194304 |
      | summary_cache_bytes   | 8388608 |
      | tail_cache_bytes      | 4194304 |
      | retention_interval_ms | 3600000 |
    When 20000 streams named "m/" each get a batch of 100 bytes with 1 copy, 512 in flight
    Then node 0 holds at least 15000 streams only on disk
    And 5000 of those streams, read in random order from node 0, each hold their batch
    And node 0 takes no transparent huge pages, whatever the host's setting
    And no node was killed or exited, every node answers, and no node's memory passed 128 MiB

  @community
  Scenario: An event-time read of a stream larger than the node's memory
    Expected: the read keeps only the events it answers with, so it costs its answer, not the
    stream. (Before: it decoded the whole stream, and one read killed the node.)
    Given a 1-node cluster of nodes limited to 128 MiB of memory each, with 8 MiB segments and:
      | tail_cache_bytes | 4194304 |
    When 1 connection each append 200 batches of 1024 KiB to stream "big", 4 in flight
    Then an event-time read of stream "big" for 10 events is answered with at most that many, or refused
    And no node was killed or exited, every node answers, and no node's memory passed 96 MiB

  @community
  Scenario: More bytes of appends in flight than the node's memory
    Expected: the node reads a connection only while the requests it holds are within
    `inflight_bytes`, so the senders wait and every append is acknowledged. (Before: 16,384
    appends in flight whatever their size.)
    Given a 1-node cluster of nodes limited to 384 MiB of memory each, with 32 MiB segments and:
      | tail_cache_bytes | 4194304  |
      | inflight_bytes   | 33554432 |
    When 8 connections each append 12 batches of 8000 KiB to stream "big", 12 in flight
    Then no node was killed or exited, every node answers, and no node's memory passed 288 MiB

  @community
  Scenario: Compressed batches that decompress to a thousand times their size
    Expected: the node decompresses a client's lz4 block once before it acknowledges it, and
    charges the block's raw length against `inflight_bytes` first, so blocks of zeros of
    ~130 KiB each that decompress to 32 MiB cost the budget, not a decompression on every
    worker thread at once; and the buffer goes back to the system once freed, not kept by each
    thread's arena (the Community node's glibc malloc, `large_blocks_back_at_once`). (Before:
    each was charged its ~130 KiB frame: 137 MiB on 4 cores, and the Community node 155 after
    the charge until its arenas let go, 65 since. The Enterprise node peaks at 79 in CI, 102 to
    108 on 4 cores under a cgroup.)
    Given a 1-node cluster of nodes limited to 384 MiB of memory each, with 32 MiB segments and:
      | tail_cache_bytes | 4194304  |
      | inflight_bytes   | 33554432 |
    When 16 connections each append 8 lz4 blocks of zeros of 32000 KiB to stream "big", 8 in flight
    Then no node was killed or exited, every node answers, and no node's memory passed 124 MiB

  @community
  Scenario: Readers that open every feed a connection may carry and stop reading
    Expected: a feed reads ahead only once its connection has room for it, so a connection that
    takes nothing costs what it may queue (`CONN_OUT_BYTES`, 64 MiB), not a read-ahead per
    feed. (Before: 1,024 feeds held 1 GiB a connection.)
    Given a 1-node cluster of nodes limited to 384 MiB of memory each, with 8 MiB segments and:
      | tail_cache_bytes | 4194304 |
    When 1 connection each append 100 batches of 1024 KiB to stream "big", 4 in flight
    And 2 connections each open 1024 live feeds of stream "big" from the start and stop reading
    And 3 seconds pass
    Then no node was killed or exited, every node answers, and no node's memory passed 256 MiB

  @enterprise
  Scenario: Readers that open feeds through a node that does not store the stream and stop reading
    Expected: a relayed feed (`relay_feed`) takes room on its reader's connection before it
    reads a frame from the stream's node, as a local feed does, so a connection that takes
    nothing costs what it may queue (`CONN_OUT_BYTES`, 64 MiB). (Before: each feed held the
    frames its own connection to the stream's node read ahead, outside that room: four, and
    one more on its way.)
    Given a 3-node cluster of nodes limited to 384 MiB of memory each, with 8 MiB segments and:
      | tail_cache_bytes | 4194304                |
      | streams          | {"big": {"copies": 1}} |
    When 1 connection each append 100 batches of 1024 KiB to stream "big", 4 in flight
    And 1 connection each open 256 live feeds of stream "big" from the start through a node that does not store it and stop reading
    And 3 seconds pass
    Then no node was killed or exited, every node answers, and no node's memory passed 256 MiB

  @community
  Scenario: Hostile frames and requests
    Expected: a frame over the limit is refused on its length; a first frame over what a hello
    needs is refused before anyone has shown a token; a read that asks for everything and a
    fetch of very many ids are answered within a frame; a cursor and a position of more
    writers than a cursor may name are refused.
    Given a 1-node cluster of nodes limited to 256 MiB of memory each, with 8 MiB segments and:
      | tail_cache_bytes | 4194304 |
    When 1 connection each append 40 batches of 1024 KiB to stream "big", 4 in flight
    And 100 connections each claim a frame of 4095 MiB, send 0 KiB of it and stay open
    And 100 connections each claim a frame of 16 MiB, send 15000 KiB of it and stay open
    And a client asks for all of stream "big" in one read
    And a client reads stream "big" from a cursor of 100000 writers
    And a client fetches 100000 batches of stream "big" by id in one request
    And a client commits a position of 100000 writers on stream "big"
    Then the node refused 2 of those requests
    And no node was killed or exited, every node answers, and no node's memory passed 160 MiB

  @community
  Scenario: A log at its cap, under writers that restart, holds its index and its memory
    Expected: once the log is at `retention_bytes`, every pass drops the oldest segment and
    copies forward what stream "slow" still retains in it, and a writer that restarts begins
    new writer logs. What the node retains is then flat, and so are its index's entries for the
    segments it keeps and its memory. So are its writer logs in RAM: one whose batches
    retention took holds nothing but its frontier, and leaves RAM for a record on disk at the
    next checkpoint, so they count the last few starts' logs, not all 240 begun (    finding 8). Out of RAM, and after a restart, what retention took is still refused, not
    stored again: its writer's later starts closed that epoch (the CursorBound model in crates/models/src/cursor.rs).
    Given a 1-node cluster of nodes limited to 256 MiB of memory each, with 1 MiB segments and 4 MiB retention and:
      | dedup_window_ms | 300000 |
      | tail_cache_bytes      | 4194304                              |
      | retention_interval_ms | 200                                  |
      | streams               | {"slow": {"retention_bytes": 65536}} |
    When 4 writers that start 30 times each append, at every start, 20 batches of 16 KiB to stream "fast" and 20 batches of 100 bytes to stream "slow"
    Then node 0's metrics count at most 48 writer logs and at most 200 index entries for the segments it keeps
    And node 0's cleaner copied batches forward
    And the first batch of writer 0's first start to stream "slow" of 100 bytes, sent again, is refused
    When node 0 is killed and restarted
    Then node 0's metrics count at most 48 writer logs and at most 200 index entries for the segments it keeps
    And the first batch of writer 0's first start to stream "slow" of 100 bytes, sent again, is refused
    And no node was killed or exited, every node answers, and no node's memory passed 96 MiB

  @community
  Scenario: Dedup ids on many streams stay within the cross-stream cap
    Expected: past `dedup_max_total_entries` every stream's window shortens, as one stream's does
    at its own cap, and a map the cap empties gives its room back. Before the cap every stream
    kept its ids for the whole window (docs/MEMORY.md, dedup's row), and these 8 million ids took
    the node past its limit. The cap is named here because a runner without root has no cgroup
    for the node to read; under one, unset, it is an eighth of the limit (about 1.2 million ids
    at 256 MiB: the memory plan, `props_config`).
    Given a 1-node cluster of nodes limited to 256 MiB of memory each, with 8 MiB segments and:
      | dedup_window_ms         | 600000  |
      | hot_streams_bytes       | 4194304 |
      | dedup_max_total_entries | 1200000 |
      | tail_cache_bytes        | 4194304 |
    When 4000 streams named "d/" each get 2000 events with dedup ids of their own, 256 in flight
    Then node 0's metrics count at most 2000000 dedup ids
    And no node was killed or exited, every node answers, and no node's memory passed 192 MiB

  @community
  Scenario: Dedup ids past the cross-stream cap within one second stay within it
    Expected: the cap holds after every batch, the current second's ids too: past it, once
    only that second's are left, the largest streams' indexes go whole. Before, a second's
    ids were kept whatever the cap, and a node that takes more ids a second than its cap
    (a release build at this scenario's size above: 3.5 to 4.9 million against 1.2 million)
    kept them all. A cap a debug build passes in a second makes the same case on every
    pull request; what the cap drops of the second is counted on `/metrics`, as dedup ids
    are best effort past it.
    Given a 1-node cluster of nodes limited to 256 MiB of memory each, with 8 MiB segments and:
      | dedup_window_ms         | 600000 |
      | dedup_max_total_entries | 20000  |
    When 200 streams named "d/" each get 2000 events with dedup ids of their own, 256 in flight
    Then node 0's metrics count at most 20000 dedup ids
    And node 0's metrics say the cap dropped dedup ids of the current second
    And no node was killed or exited, every node answers, and no node's memory passed 192 MiB

  @stress @community
  Scenario: A million streams of one batch each, read in random order, then a restart
    Expected: as the first scenario, at the size the plan names (the design notes, F12); the
    restart reads the log's tail, not every stream, so it needs no more than the node did.
    Given a 1-node cluster of nodes limited to 1024 MiB of memory each, with 8 MiB segments and:
      | dedup_window_ms | 300000 |
      | hot_streams_bytes   | 33554432 |
      | summary_cache_bytes | 33554432 |
      | tail_cache_bytes    | 4194304  |
    When 1000000 streams named "m/" each get a batch of 100 bytes with 1 copy, 2048 in flight
    Then 200000 of those streams, read in random order from node 0, each hold their batch
    And no node was killed or exited, every node answers, and no node's memory passed 640 MiB
    When node 0 is killed and restarted
    Then 20000 of those streams, read in random order from node 0, each hold their batch
    And no node was killed or exited, every node answers, and no node's memory passed 640 MiB

  @stress @community
  Scenario: One stream of very many writer logs
    Expected (not a bound: docs/MEMORY.md, finding 8): a stream is in RAM whole, so this costs
    ~1.7 KB a writer log whatever the budget; the node survives it at this size, a restart
    included, and answers a status that no longer fits a frame with an error, not by dying.
    Given a 1-node cluster of nodes limited to 2048 MiB of memory each, with 8 MiB segments and:
      | dedup_window_ms | 300000 |
      | hot_streams_bytes | 16777216 |
    When stream "one" gets a batch of 100 bytes from each of 300000 writers, 2048 in flight
    And a client asks for all of stream "one" in one read
    And a client reads stream "one" from a cursor of 200000 writers
    And a client fetches 200000 batches of stream "one" by id in one request
    And a client asks node 0 for its status
    And node 0 is killed and restarted
    Then no node was killed or exited, every node answers, and no node's memory passed 1024 MiB

  @stress @community
  Scenario: Writers that append out of order while live feeds follow them
    Expected: a batch past a gap is in the log like any other, and a live feed of the stream
    holds its sequence, not the batch, until the gap is filled. (Before: every feed held every
    batch: 240 MB behind gaps and 4 feeds took the node to 987 MiB.)
    Given a 1-node cluster of nodes limited to 256 MiB of memory each, with 8 MiB segments and:
      | tail_cache_bytes | 4194304 |
    When 1 connections each open 4 live feeds of stream "gaps" from now and stop reading
    And 8 writers each append 3000 batches of 10000 bytes to stream "gaps", the last sequence first
    Then no node was killed or exited, every node answers, and no node's memory passed 192 MiB

  @stress @community
  Scenario: Large batches in flight on many connections
    Expected: as the scenario above, at 8 GiB of appends in flight against 512 MiB.
    Given a 1-node cluster of nodes limited to 512 MiB of memory each, with 64 MiB segments and 2048 MiB retention and:
      | tail_cache_bytes | 4194304  |
      | inflight_bytes   | 67108864 |
    When 16 connections each append 64 batches of 8000 KiB to stream "big", 64 in flight
    Then no node was killed or exited, every node answers, and no node's memory passed 448 MiB

  @stress @community
  Scenario: Many connections of stalled feeds and reads
    Expected: 64 MiB a connection at most, whatever it asked for.
    Given a 1-node cluster of nodes limited to 1024 MiB of memory each, with 16 MiB segments and:
      | tail_cache_bytes | 4194304 |
    When 1 connection each append 300 batches of 1024 KiB to stream "big", 4 in flight
    And 8 connections each open 1024 live feeds of stream "big" from the start and stop reading
    And 10 seconds pass
    Then no node was killed or exited, every node answers, and no node's memory passed 768 MiB

  @stress @community
  Scenario: Dedup ids on many streams, a compacted stream of many keys, many reader groups
    Expected (not bounds: findings 10 and 11, and dedup's row): each of these is in RAM by
    design and grows with what clients send; the node survives them at this size, the answer
    with every key and a restart included.
    Given a 1-node cluster of nodes limited to 2048 MiB of memory each, with 8 MiB segments and:
      | dedup_window_ms | 300000 |
      | hot_streams_bytes | 16777216                       |
      | compacted_stream_bytes_max | 268435456              |
      | streams           | {"state": {"compacted": true}} |
    When 100000 streams named "d/" each get 20 events with dedup ids of their own, 1024 in flight
    And stream "state" gets 500000 keys with values of 200 bytes
    And a client asks for the newest value of every key of stream "state"
    And 100000 reader groups each commit a position on stream "state"
    And node 0 is killed and restarted
    Then no node was killed or exited, every node answers, and no node's memory passed 1536 MiB

  @stress @enterprise
  Scenario: A replaced node pulls everything, under retention and the cleaner, then a restart
    Expected: repair follows the peer's log a page at a time, and the streams it wakes on the
    peer and stores on the new node leave RAM between passes; the node cap drops segments
    while the cleaner copies forward what the class's streams retain, and the streams it
    copies for leave RAM within its pass. (Before: the pass held all 200,000: 830 MiB.)
    Given a 3-node cluster of nodes limited to 1024 MiB of memory each, with 8 MiB segments and 256 MiB retention and:
      | dedup_window_ms | 300000 |
      | hot_streams_bytes | 16777216                               |
      | streams           | {"m/*": {"retention_bytes": 1000000}} |
    When 200000 streams named "m/" each get a batch of 200 bytes with 2 copies, 2048 in flight
    And 1 connection each append 400 batches of 1024 KiB to stream "big", 4 in flight
    And node 2 is replaced by an empty one
    And repair on node 2 has nothing left to pull
    Then 20000 of those streams, read in random order from node 2, each hold their batch
    When node 0 is killed and restarted
    Then no node was killed or exited, every node answers, and no node's memory passed 768 MiB

  @stress @community
  Scenario: Frames that claim what they do not send, from many connections
    Expected: nothing is reserved for a frame over the limit, and a connection that has not
    said hello gets 64 KiB.
    Given a 1-node cluster of nodes limited to 256 MiB of memory each, with 8 MiB segments and:
      | tail_cache_bytes | 4194304 |
    When 2000 connections each claim a frame of 4095 MiB, send 0 KiB of it and stay open
    And 2000 connections each claim a frame of 16 MiB, send 15000 KiB of it and stay open
    Then no node was killed or exited, every node answers, and no node's memory passed 128 MiB

  @stress @community
  Scenario: Frames that a client that said hello claims and does not finish, from many connections
    Expected: a frame's bytes wait for room in the node's budget of requests held in memory
    (`inflight_bytes`) before they are read, so 200 connections each 15 MiB into a 16 MiB frame
    hold no more than that budget between them. (Before: each connection read its frame into
    its buffer first, 3 GiB.)
    Given a 1-node cluster of nodes limited to 256 MiB of memory each, with 8 MiB segments and:
      | tail_cache_bytes | 4194304  |
      | inflight_bytes   | 33554432 |
    When 200 connections that said hello each claim a frame of 16 MiB, send 15000 KiB of it and stay open
    Then no node was killed or exited, every node answers, and no node's memory passed 160 MiB
