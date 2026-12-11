@storage @enterprise
Feature: A feed of several streams holds a bounded number of batches behind gaps
  A feed of several streams follows the node's log. A batch a writer sends past a gap in its
  log is held, as its sequence, until the gap is filled. An operator caps how many a feed holds
  (`max_held_batches_per_feed`). Past it the feed ends, saying why, and the node's log says so
  too; its client opens it again, and the feed holds afresh from none.

  Scenario: A feed that would hold past its cap behind a writer's gap ends, saying why
    Given a 1-node cluster with 1 MiB segments, where a feed holds at most 4 batches behind gaps
    When a client follows stream "s" with one feed
    And a writer of stream "s" leaves a gap and sends 6 batches past it, each followed by another writer's
    Then the client's feed ends, saying "max_held_batches_per_feed"
    And node 0's log says "max_held_batches_per_feed (4)"
