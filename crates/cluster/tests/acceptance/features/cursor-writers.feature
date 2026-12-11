@cursor @enterprise
Feature: A reader's cursor across writers that never come back
  A producer named after its pod is a new writer on every rollout, eviction and drain, and the
  writer before it never writes again. A reader of its stream reads on past any number of such
  writers, through a node killed and restarted, and so does a reader resumed from its group's
  commit: a writer log retention took all of on every node takes no entry of its position,
  one a node never held because it was down included.

  Background:
    Given a 3-node cluster with 1 MiB segments, where stream "pods" keeps 10 seconds

  Scenario: A reader reads on past more writers than a position names, once retention took what they sent, across a node killed and restarted
    When 1500 writers "pod-N" of stream "pods" send an event each, a new name each, while a reader of group "g" reads along
    And node 2 is killed
    And 1000 writers "pod-N" of stream "pods" send an event each, a new name each, while a reader of group "g" reads along
    And the killed node is started
    And 1700 writers "pod-N" of stream "pods" send an event each, a new name each, while a reader of group "g" reads along
    And writers "pod-N" of stream "pods" go on sending, a new name each, until the reader's position names none of them for N from 1500 to 2499
    Then no poll of the reader was refused, and it read each start's event once
    When the reader commits
    Then an event writer "pod-late" of stream "pods" sends as a new start is read by the reader, and by a reader of group "g" resumed from its commit
