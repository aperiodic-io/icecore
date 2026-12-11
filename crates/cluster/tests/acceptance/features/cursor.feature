@cursor @enterprise
Feature: A reader's cursor across writer starts
  Every start of a producer is a new writer log, and a reader's position names where it
  stands in each log it has read. A producer that crash-loops starts hundreds of times a day.
  A reader of its stream reads on past any number of its starts, through a node killed and
  restarted, and so does a reader resumed from its group's commit: the epochs of a writer it
  has read to their end take one entry of its position. A group reopens at its last
  acknowledged commit whichever node its client asks first, one that missed the commit too.
  A commit behind the group's, a late or retried one, does not move it back; a rewind does,
  and a reader from before the rewind does not undo it (the Resume model's rule A).

  Background:
    Given a 3-node cluster with 1 MiB segments

  Scenario: A reader reads on past more starts of a writer than a position names, across a node killed and restarted
    When writer "crash-looping" of stream "churn" starts 1500 times, an event each start, while a reader of group "g" reads along
    And node 2 is killed
    And writer "crash-looping" of stream "churn" starts 1000 times, an event each start, while a reader of group "g" reads along
    And the killed node is started
    And writer "crash-looping" of stream "churn" starts 1700 times, an event each start, while a reader of group "g" reads along
    Then no poll of the reader was refused, and it read each start's event once
    When the reader commits
    Then an event writer "crash-looping" of stream "churn" sends as a new start is read by the reader, and by a reader of group "g" resumed from its commit
    And a reader of stream "churn" from where it ended before the fold, past what a node takes, reads nothing while node 1 is killed, and reads an event writer "crash-looping" sent meanwhile once the node is started

  # A commit is acknowledged on two nodes; the third, down meanwhile and not yet repaired, holds
  # an older position or none (these nodes repair only when a scenario says so, and node 2 is
  # checked behind on both sides of the reopen). A reopen asks as many nodes as meet every two,
  # and keeps the newest by the order each node keeps its record by (the Resume model in
  # crates/models/src/consumers.rs: the one-node read Jepsen's cursor workload caught, a group
  # resumed at 15 after 18; a late commit is the ordering rule's, MC_resume_node_time).
  Scenario: A group reopens at its last acknowledged commit through a node that missed it
    When a writer appends 10 batches of 100 bytes with 2 copies
    And reader group "g" commits a position in the writer's stream at batch 5 through node 0
    And node 2 is killed
    And reader group "g" commits a position in the writer's stream at batch 9 through node 0
    And the killed node is started
    Then node 2 does not hold reader group "g"'s position in the writer's stream at batch 9
    And a reader of reader group "g" whose client asks node 2 first resumes at batch 9 of the writer's stream
    And node 2 does not hold reader group "g"'s position in the writer's stream at batch 9

  Scenario: A late commit does not move a group back, across a node killed and restarted
    When a writer appends 10 batches of 100 bytes with 2 copies
    And reader group "g" commits a position in the writer's stream at batch 9 through node 0
    And reader group "g" commits a position in the writer's stream at batch 5 through node 1
    And node 0 is killed and restarted
    Then a reader of reader group "g" whose client asks node 1 first resumes at batch 9 of the writer's stream
    And a reader of reader group "g" whose client asks node 0 first resumes at batch 9 of the writer's stream

  Scenario: A rewound group resumes where it was taken back, though a reader from before the rewind commits after it
    When a writer appends 10 batches of 100 bytes with 2 copies
    And reader group "g" commits a position in the writer's stream at batch 9 through node 0
    And a reader of reader group "g" resumes, and an operator rewinds the group to batch 2 of the writer's stream
    And the reader of reader group "g" from before the rewind commits batch 10 of the writer's stream
    And node 1 is killed and restarted
    Then a reader of reader group "g" whose client asks node 1 first resumes at batch 2 of the writer's stream
    And a reader of reader group "g" whose client asks node 2 first resumes at batch 2 of the writer's stream
