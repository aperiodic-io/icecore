@storage @enterprise
Feature: A stream holds a bounded number of writer logs
  A stream in a node's RAM is there whole, with every writer log that holds something: one per
  producer start. An operator caps how many a client may open in one stream
  (`max_writer_logs_per_stream`). Past it a new writer's append is refused before anything is
  stored, and the node's log says why. The writers the stream holds go on, and their retries
  are taken, so nothing acknowledged is lost.

  Scenario: A stream at its cap refuses a new writer and takes its writers' retries, across a restart
    Given a 3-node cluster with 1 MiB segments, where a stream holds at most 2 writer logs
    When a writer of stream "s" sends its batch 0 with 2 copies
    And a writer of stream "s" sends its batch 0 with 2 copies
    Then a new writer of stream "s" is refused by node 0
    And node 0's log says "past max_writer_logs_per_stream (2)"
    And a retry of batch 0 of stream "s" is acknowledged by node 0
    When node 0 is killed and restarted
    Then a new writer of stream "s" is refused by node 0
    And a retry of batch 0 of stream "s" is acknowledged by node 0
