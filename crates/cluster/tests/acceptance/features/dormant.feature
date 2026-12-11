@dormant @enterprise
Feature: Streams nobody uses leave RAM and come back from disk unchanged
  A node holds in RAM only the streams in use; an idle one is a summary on disk. Many streams,
  most of them idle, survive a node's crash and the loss of a node's disk: every acknowledged
  batch is still served, and repair refills a replaced node without every peer holding every
  stream in RAM.

  Scenario: Many streams, mostly dormant, survive a restart and a node replacement
    Given a 3-node cluster with 1 MiB segments, where idle streams leave RAM
    When 2000 streams each get a batch of 300 bytes with 2 copies
    And a writer appends 1000 batches of 1000 bytes with 2 copies
    Then node 0 holds at least 1500 streams only on disk
    When node 1 is killed and restarted
    Then every acknowledged batch is readable from node 1
    And node 1 holds at least 1500 streams only on disk
    When node 2 is replaced by an empty one
    And repair has run on every node
    Then every acknowledged batch is held by all 3 nodes
    And every acknowledged batch is readable from node 2

  # Over its budget a node seals its active segment early once it holds a 64th of a segment,
  # and the streams written after the last such seal stay in RAM: here no more than the budget
  # or 64 KiB of the log hold (about 170 of these), wherever the seals fall in the burst
  # (docs/MEMORY.md, finding 5).
  Scenario: Streams that come faster than their segment fills leave RAM all the same
    Given a 3-node cluster with 4 MiB segments, where idle streams leave RAM, with 256 KiB for streams in RAM
    When 2000 streams each get a batch of 300 bytes with 2 copies
    Then node 0 holds at least 1500 streams only on disk
    And every acknowledged batch is readable from node 0
    When node 0 is killed and restarted
    Then every acknowledged batch is readable from node 0

  Scenario: A node of more writer logs than a status names says how many there are, across a restart
    A status names at most 4096 logs, the first in order, so it fits a frame however many the
    node holds (before: past ~150k logs it did not, and the connection dropped), and it says
    how many there are, so an operator knows the list is cut.
    Given a 1-node cluster with 1 MiB segments, where idle streams leave RAM
    When stream "many" gets a batch of 100 bytes from each of 5000 writers, 256 in flight
    And node 0 is killed and restarted
    Then node 0's status names the first 4096 of its 5000 writer logs and says it holds 5000
