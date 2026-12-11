@tail @enterprise
Feature: A reader follows a session live and resumes where it stopped
  A UI shows a session as it happens. It opens a feed of the session's stream from its own
  position and gets every batch from there, then each new one as it is stored. When its
  connection or its node goes, it opens a feed again from the position after the last batch
  it received, through any node, and gets the rest: nothing twice and nothing missed.

  Scenario: A live tail resumes through another node after its node is killed
    Given a 3-node cluster with 1 MiB segments
    When a writer appends 10 batches of 500 bytes to stream "acme/session-1" with 2 copies
    And a reader tails stream "acme/session-1" from its start through node 0
    Then the reader has received the writer's first 10 batches, each once and in order
    When the writer appends 5 more batches
    Then the reader has received the writer's first 15 batches, each once and in order
    When node 0 is stopped
    And the writer appends 5 more batches
    And the reader tails on from its position through node 1
    And the writer appends 5 more batches
    Then the reader has received the writer's first 25 batches, each once and in order

  # A reader waits on its tail rather than polling: it is sent nothing while the stream
  # is quiet, and an event as soon as one is stored.
  Scenario: A tail of a quiet stream waits, and gets an append as soon as it is stored
    Given a 1-node cluster with 1 MiB segments
    When a reader tails stream "acme/quiet" from its start through node 0
    Then the reader receives nothing for 1000 ms
    When a writer appends 1 batches of 500 bytes to stream "acme/quiet" with 1 copy
    Then the reader receives the writer's first 1 batches within 500 ms
    And the reader receives nothing for 500 ms
    When the writer appends 1 more batches
    Then the reader receives the writer's first 2 batches within 500 ms

  @tail-moves
  Scenario: A live tail ends when its stream leaves its node, and resumes through another
    Given a 3-node cluster with 1 MiB segments
    When a writer appends 10 batches of 500 bytes to stream "acme/session-1" with 2 copies
    And a reader tails stream "acme/session-1" from its start through node 0
    Then the reader has received the writer's first 10 batches, each once and in order
    When the operator gives every node the list of the nodes other than node 0
    Then the reader's tail ends, and says the stream is no longer its node's
    When the writer appends 5 more batches
    And the reader tails on from its position through node 1
    Then the reader has received the writer's first 15 batches, each once and in order

  # A feed with no position (of every stream on the node, or one stream from its start or
  # from now by the node's log, as an older client asks) has nothing to resume from, and of
  # every stream it is every tenant's: each node refuses it, saying what a feed needs.
  Scenario: A feed without a position is refused, and a tail from a cursor is not
    Given a 3-node cluster with 1 MiB segments
    When a writer appends 10 batches of 500 bytes to stream "acme/session-1" with 2 copies
    Then a client is refused a live feed of every stream, and of stream "acme/session-1" from its start or from now without a cursor, by every node
    When a reader tails stream "acme/session-1" from its start through node 0
    Then the reader has received the writer's first 10 batches, each once and in order
