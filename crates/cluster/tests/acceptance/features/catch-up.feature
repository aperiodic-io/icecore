@storage @enterprise
Feature: A reader catching up does not hold back the live feeds
  A reader far behind (a consumer started late, replaying a stream from its start) reads its
  backlog from the node's absorbed segments, a megabyte an answer, as fast as answers come. The
  node reads and encodes those answers on a thread of their own, not on the one that serves its
  live feeds and its appends: the live feeds keep their latency while the reader catches up.

  Scenario: A live feed keeps its latency while a reader replays a backlog from its start
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 20000 batches of 4000 bytes to stream "history" with 1 copy
    And a client follows stream "live" with one feed
    Then batches appended to the followed stream for 3 seconds reach the feed, 99 of every 100 within 250 milliseconds
    When a reader reads stream "history" from its start, over and over
    Then batches appended to the followed stream for 5 seconds reach the feed, 99 of every 100 within 250 milliseconds, and on average within 2 times as long as before the reader
