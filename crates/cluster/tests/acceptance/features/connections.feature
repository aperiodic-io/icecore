@connections @enterprise
Feature: A client of the native port that takes nothing, or one too many, holds nothing the others need
  A node drops a connection whose client took none of its answers' bytes for
  `write_timeout_ms`, the socket's buffers full: what its answers held is given back, and a
  client that reads, however slowly, or waits with nothing to read, is kept. Past `max_conns`
  a new connection is closed at once; the metrics port has its own bound and still answers.

  Scenario: A client that stops reading its answers is dropped after the timeout
    Given a 3-node cluster with 1 MiB segments
    And node 1's config gives a client 1000 ms to take an answer
    When a writer appends 40 batches of 100000 bytes to stream "session-1" with 3 copies
    And a client asks node 1 for stream "session-1" 50 times, and reads none of the answers
    Then 5 seconds later node 1 has dropped that client
    And node 1 holds exactly the writer's 40 batches

  Scenario: Past its cap a node refuses a new connection, and still answers its metrics and the clients it serves
    Given a 1-node cluster with 1 MiB segments
    And node 0's config serves at most 4 connections
    When clients connect to node 0 until one is refused, at most 4 served
    Then a scrape of node 0's metrics is answered
    When one of those clients leaves
    Then a new client is served by node 0
