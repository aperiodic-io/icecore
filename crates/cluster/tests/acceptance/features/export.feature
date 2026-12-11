@export @community
Feature: An export class's streams are a Delta table of Parquet files that engines read
  An operator gives a node an export table (`export`, a directory or a bucket) and marks a
  class to go there (`export: true`). The node writes the class's events as Parquet files under
  `topic=<stream>/dt=<day>/`, each once, and commits them in a Delta log of its own, so DuckDB's
  `delta_scan`, DataFusion, Spark or Trino read the topic with no Leader0 decoder. The table holds
  each event once across a crash, each dedup id once although the log holds it twice, nothing
  of a stream deleted, and a trace-codec session as the events its producer sent. An operator
  may promote JSON fields to typed columns and partition by a key under the topic; past
  `max_open_partitions` a commit's events go to `_other`, so a key of many values cannot turn a
  commit into as many PUTs. A partition's small files are merged into one (`compact_files`), and
  the Delta log is checkpointed (`checkpoint_interval`), so a reader's cost stays bounded.

  Scenario: DuckDB reads the exported topic, partitioned by topic and day
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "raw.*" of node 0 to a directory every 200 ms
    When a writer appends 50 batches of 100 bytes to stream "raw.trades.binance" with 1 copy
    Then within 30 seconds DuckDB's delta_scan of the export table reads stream "raw.trades.binance"'s 50 events once each, under topic "raw.trades.binance" and day "1970-01-01", the one with no event time under the day it was accepted

  Scenario: A node killed while it exports resumes with no event twice and none lost
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "raw.*" of node 0 to a directory every 200 ms
    When a writer appends 30 batches of 100 bytes to stream "raw.trades.binance" with 1 copy
    And node 0 is killed once the export table holds a file of stream "raw.trades.binance"
    And node 0 is started
    And the writer appends 30 more batches within 30 seconds
    Then within 30 seconds the export table holds the writer's 60 events of stream "raw.trades.binance", each once

  Scenario: A deleted stream leaves the Delta table and the directory
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "raw.*" of node 0 to a directory every 200 ms
    When a writer appends 20 batches of 100 bytes to stream "raw.trades.binance" with 1 copy
    And a writer appends 20 batches of 100 bytes to stream "raw.trades.okx" with 1 copy
    And within 30 seconds the export table holds 20 events of stream "raw.trades.binance"
    And stream "raw.trades.binance" is deleted through node 0
    Then within 30 seconds the export table holds no event of stream "raw.trades.binance" and 20 of stream "raw.trades.okx"
    And within 30 seconds no Parquet file of stream "raw.trades.binance" is left in the export directory

  Scenario: Each dedup id is in the table once although the log holds it twice
    Given a 1-node cluster with 4 MiB segments
    And the operator exports class "raw" of node 0 to a directory every 200 ms
    When writers "a" and "b" each append an event with dedup key "t1" to stream "raw"
    Then stream "raw" holds 2 events on node 0
    And within 30 seconds the export table holds 1 event of stream "raw", with dedup key "t1"
    When node 0 is killed and restarted
    And writers "c" and "d" each append an event with dedup key "t1" to stream "raw"
    Then stream "raw" holds 4 events on node 0
    And within 30 seconds the export table holds 1 event of stream "raw", with dedup key "t1"

  Scenario: A cardinality bomb lands in _other, and a commit's PUTs stay bounded
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "raw.*" of node 0 to a directory every 200 ms, partitioned by the JSON field "/symbol" as "symbol" with at most 4 partitions a commit, with the double "price" from "/price"
    When a writer appends 10 batches of 50 JSON events, each of another symbol, to stream "raw.trades.binance"
    Then within 30 seconds the export table holds stream "raw.trades.binance"'s 500 events, each with its price, in at most 4 "symbol" partitions a commit and the rest under "_other"
    And node 0's metrics count 500 rows exported, in at most 5 files a commit

  Scenario: A node killed as it compacts the table leaves each event once, the partition merged
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "raw.*" of node 0 to a directory every 100 ms, merging a partition's files once it holds 2
    When a writer appends 10 batches of 100 bytes to stream "raw.trades.binance" with 1 copy
    And node 0 is killed 6 times at a moment of its passes as it compacts the export table, the writer appending 5 batches a pass apart before each, and started again
    Then within 30 seconds the export table holds the writer's 40 events of stream "raw.trades.binance", each once
    And within 30 seconds each of the export table's partitions of stream "raw.trades.binance" is one file

  Scenario: DuckDB and a restarted node read the table from its checkpoint, the commits before it deleted
    Given a 1-node cluster with 1 MiB segments
    And the operator exports class "raw.*" of node 0 to a directory every 200 ms, with a checkpoint every commit
    When a writer appends 20 batches of 100 bytes to stream "raw.trades.binance" with 1 copy
    And within 30 seconds the export table's Delta log holds a checkpoint, and its commits up to it are deleted as Delta's log cleanup does
    And node 0 is killed and restarted
    And the writer appends 20 more batches within 30 seconds
    Then within 30 seconds DuckDB's delta_scan of the export table reads stream "raw.trades.binance"'s 40 events once each
    And within 30 seconds the export table holds the writer's 40 events of stream "raw.trades.binance", each once

  @agents
  Scenario: A trace-codec session exports as the requests its producer sent
    Given a 1-node cluster with 1 MiB segments
    And the operator exports extents class "acme/*" of node 0 to a directory every 200 ms
    When the SDK sends a session of 40 requests to stream "acme/session-1" as an extents producer that resets every 8 requests
    And node 0 is killed and restarted
    Then within 30 seconds the export table holds stream "acme/session-1"'s session, its requests byte for byte, each once
