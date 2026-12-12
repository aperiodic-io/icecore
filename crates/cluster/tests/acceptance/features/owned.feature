@owned @enterprise
Feature: An owned stream has one owner, who numbers its events densely
  An agent takes its session's stream over as its owner (`Client::own`): from then on its
  events take the stream's next sequence numbers, 0, 1, 2 and on, each acknowledged once a
  majority of the stream's nodes hold it. An agent that takes the stream over later (the
  session resumed elsewhere) supersedes it: it holds every event acknowledged before, at its
  number, and the agent it superseded is refused at its next batch. A delete of the stream
  deletes it for every owner that took it over before.

  Scenario: A superseded owner stops at its next batch
    Given a 3-node cluster with 1 MiB segments
    When agent "first" takes stream "session-1" over
    And agent "first" appends 10 events to stream "session-1"
    And agent "second" takes stream "session-1" over
    Then agent "first"'s next append to stream "session-1" is refused, as another owner took over
    When agent "second" appends 5 events to stream "session-1"
    Then agent "second" reads every acknowledged event of stream "session-1" at its number, 15 of them

  Scenario: No sequence number is lost or given twice across takeovers with a node killed
    Given a 3-node cluster with 1 MiB segments
    When agent "first" takes stream "session-1" over
    And agent "first" appends 20 events to stream "session-1"
    And node 1 is stopped
    And agent "second" takes stream "session-1" over
    Then agent "second" reads every acknowledged event of stream "session-1" at its number, 20 of them
    When agent "second" appends 10 events to stream "session-1"
    And node 1 is started
    And node 2 is stopped
    And agent "third" takes stream "session-1" over
    And agent "third" appends 5 events to stream "session-1"
    And node 2 is started
    And node 0 is killed and restarted
    Then agent "third" reads every acknowledged event of stream "session-1" at its number, 35 of them
    And agent "second"'s next append to stream "session-1" is refused, as another owner took over

  Scenario: A delete during a takeover deletes the stream for its owners, and its name starts again at 0
    Given a 3-node cluster with 1 MiB segments
    When agent "first" takes stream "session-1" over
    And agent "first" appends 10 events to stream "session-1"
    And node 2 is stopped
    And agent "second" takes stream "session-1" over
    And stream "session-1" is deleted through node 0
    Then agent "second"'s next append to stream "session-1" is refused, as the stream is deleted
    And agent "first"'s next append to stream "session-1" is refused, as the stream is deleted
    When node 2 is started
    And agent "third" takes stream "session-1" over
    Then agent "third" reads every acknowledged event of stream "session-1" at its number, 0 of them
    When agent "third" appends 3 events to stream "session-1"
    And node 1 is killed and restarted
    Then agent "third" reads every acknowledged event of stream "session-1" at its number, 3 of them

  Scenario: A delete of a stream its owner has written nothing to yet deletes it for that owner
    Given a 3-node cluster with 1 MiB segments
    When agent "first" takes stream "session-2" over
    And stream "session-2" is deleted through node 1
    Then agent "first"'s next append to stream "session-2" is refused, as the stream is deleted
    When agent "second" takes stream "session-2" over
    And agent "second" appends 2 events to stream "session-2"
    Then agent "second" reads every acknowledged event of stream "session-2" at its number, 2 of them

  Scenario: Retention turns an owned stream's log over, and a takeover numbers on from where it was
    Given a 3-node cluster with 1 MiB segments, where stream "session-3" keeps 2 seconds
    When agent "first" takes stream "session-3" over
    And agent "first" appends 10 events to stream "session-3"
    Then within 30 seconds retention has taken the first 10 events of stream "session-3" from every node
    When node 2 is killed and restarted
    And agent "second" takes stream "session-3" over
    And agent "second" appends 3 events to stream "session-3"
    Then agent "first"'s next append to stream "session-3" is refused, as another owner took over

  Scenario: A takeover after the stream's nodes moved keeps every event, with the node the move kept down
    The operator moves the stream: two of its three nodes hand it to two others and give it up.
    The one node the list kept is down before any owner writes again, so the next owner takes
    over from the two that got the stream by hand-off alone. They say how much of the log
    they hold, and the owner numbers on from there, never over an acknowledged event.
    Given a 5-node cluster with 1 MiB segments
    When the operator gives every node the list of all 5 nodes
    And the cluster has settled
    And agent "first" takes stream "session-7" over
    And agent "first" appends 10 events to stream "session-7"
    And agent "first" is done with stream "session-7"
    And the operator gives every node a list that leaves out two of stream "session-7"'s nodes
    And the cluster has settled
    And the one node of the stream that the list kept is stopped
    And agent "second" takes stream "session-7" over
    Then agent "second" reads every acknowledged event of stream "session-7" at its number, 10 of them
    When agent "second" appends 3 events to stream "session-7"
    Then agent "second" reads every acknowledged event of stream "session-7" at its number, 13 of them

  Scenario: A takeover while the stream moves waits for its new nodes, and then keeps every event
    The operator moves the stream, and the one node the list kept goes down before the others
    hand it off. The two nodes the list put it on hold none of it yet: they promise nothing
    until they have settled under the list, and when they do they take the copies of the
    stream's earlier nodes. The next owner then numbers on from where the stream was.
    Given a 5-node cluster with 1 MiB segments, where only a scenario's repair runs
    When the operator gives every node the list of all 5 nodes
    And the cluster has settled
    And agent "first" takes stream "session-8" over
    And agent "first" appends 10 events to stream "session-8"
    And agent "first" is done with stream "session-8"
    And the operator gives every node a list that leaves out two of stream "session-8"'s nodes
    And the one node of the stream that the list kept is stopped
    Then agent "second" taking stream "session-8" over is refused, as its new nodes have not settled
    When the one node of the stream that the list kept is started
    And the two nodes the list moved stream "session-8" to settle under it
    And the one node of the stream that the list kept is stopped
    And agent "second" takes stream "session-8" over
    Then agent "second" reads every acknowledged event of stream "session-8" at its number, 10 of them

  Scenario: A node down while retention turned the log over is brought up by the next takeover
    A node that missed events while the others' retention took them can be sent them by no
    node: the owner tells it where retention left the log, and it holds what lies below as
    gone, as the others do. Else, with another node down, no takeover could finish.
    Given a 3-node cluster with 1 MiB segments, where stream "session-6" keeps 2 seconds
    When agent "first" takes stream "session-6" over
    And node 2 is stopped
    And agent "first" appends 10 events to stream "session-6"
    Then within 30 seconds retention has taken the first 10 events of stream "session-6" from every node up
    When node 2 is started
    And node 0 is stopped
    And agent "second" takes stream "session-6" over
    And agent "second" appends 3 events to stream "session-6"
    Then agent "first"'s next append to stream "session-6" is refused, as another owner took over

  Scenario: A checkpoint survives retention, and the next owner resumes from it with a node down
    An agent writes a checkpoint of its state into its stream. Retention takes what lies
    before it and nothing from it on, on every node, across a restart, and the next agent to
    take the stream over is handed the checkpoint and reads every event after it.
    Given a 3-node cluster with 1 MiB segments, where stream "session-7" keeps 2 seconds
    When agent "first" takes stream "session-7" over
    And agent "first" appends 4 events to stream "session-7"
    And agent "first" writes a checkpoint to stream "session-7"
    And agent "first" appends 5 events to stream "session-7"
    Then within 30 seconds retention has taken the first 4 events of stream "session-7" from every node
    And after 4 more seconds every node up still holds stream "session-7" from its checkpoint on
    When node 2 is killed and restarted
    And node 0 is stopped
    And agent "second" takes stream "session-7" over
    Then agent "second" is handed stream "session-7"'s checkpoint, and reads every acknowledged event from it on
    And after 4 more seconds every node up still holds stream "session-7" from its checkpoint on

  Scenario: A handoff reaches every reader and the next owner, and fences no one
    An agent that hands its stream off writes a handoff naming who it hands to, with a note.
    Readers read it as the stream's last event, typed; whoever takes the stream over next is
    told it, whether or not it is the one named.
    Given a 3-node cluster with 1 MiB segments
    When agent "first" takes stream "session-8" over
    And agent "first" appends 3 events to stream "session-8"
    And agent "first" hands stream "session-8" off to "reviewer", noting "tests pass, over to you"
    Then within 20 seconds a reader of every node reads agent "first"'s handoff to "reviewer" as stream "session-8"'s last event, typed as a handoff
    When node 1 is stopped
    And agent "next" takes stream "session-8" over
    Then agent "next" is told stream "session-8"'s last word is agent "first"'s handoff to "reviewer", noting "tests pass, over to you"
    And agent "first"'s next append to stream "session-8" is refused, as another owner took over

  Scenario: A reader of any node never reads a superseded owner's event, across a node killed and restarted
    Given a 3-node cluster with 1 MiB segments
    When agent "first" takes stream "session-4" over
    And agent "first" appends 5 events to stream "session-4"
    And node 2 is stopped
    And agent "second" takes stream "session-4" over
    And node 2 is started
    Then agent "first"'s next append to stream "session-4" is refused, as another owner took over
    When agent "second" appends 3 events to stream "session-4"
    Then within 20 seconds a reader of every node reads exactly the acknowledged events of stream "session-4", 8 of them
    When node 2 is killed and restarted
    And agent "second" appends 1 events to stream "session-4"
    Then within 20 seconds a reader of every node reads exactly the acknowledged events of stream "session-4", 9 of them

  Scenario: A node down for an owner's append reads it once it is back, with no append after
    Given a 3-node cluster with 1 MiB segments
    When agent "first" takes stream "session-idle" over
    And node 2 is stopped
    And agent "first" appends 5 events to stream "session-idle"
    And node 2 is started
    Then within 20 seconds a reader of every node reads exactly the acknowledged events of stream "session-idle", 5 of them

  Scenario: An operator reads who holds an owned stream's pen, with a node down
    `icecore-node owner <stream>` asks each node for its copy of the stream: the epoch it is
    fenced at (the owner that holds the pen), the runs of the log (each owner's epoch and
    first sequence number), how many events it holds, and whether it is deleted.
    Given a 3-node cluster with 1 MiB segments
    When agent "first" takes stream "session-5" over
    And agent "first" appends 4 events to stream "session-5"
    And agent "second" takes stream "session-5" over
    And agent "second" appends 2 events to stream "session-5"
    Then the operator's owner command shows every node of stream "session-5" fenced at agent "second", holding 6 events in runs of agent "first" from 0 and agent "second" from 4
    When node 2 is stopped
    And stream "session-5" is deleted through node 0
    Then the operator's owner command shows stream "session-5" deleted on nodes 0 and 1, and that node 2 did not answer

  @agents
  Scenario: An owner is refused a stream of an extents class, whose retention never keeps a checkpoint
    Given a 3-node cluster with 1 MiB segments, where stream "tools/*" keeps 60 seconds as an extents class
    Then agent "first" taking stream "tools/run-1" over is refused, as its class's retention cuts it another way
    When agent "first" takes stream "session-9" over
    And agent "first" appends 2 events to stream "session-9"
    Then agent "first" reads every acknowledged event of stream "session-9" at its number, 2 of them

  Scenario: The node running an owner is killed mid-append: the agent claims again elsewhere, and no event is lost or stored twice
    An agent's owner runs on one node of the cluster. That node killed while the agent
    appends, the agent does not know whether its append in flight was stored. It claims the
    stream again, through a node up: the claim holds every acknowledged event, and its next
    sequence number says whether that append was stored; if not, the agent sends it again
    there.
    Given a 3-node cluster with 1 MiB segments
    When agent "first" takes stream "session-10" over through node 0
    And agent "first" appends 5 events to stream "session-10"
    And node 0 is killed while agent "first" appends 200 events to stream "session-10", and agent "first" claims it again and sends on
    Then agent "first" reads every acknowledged event of stream "session-10" at its number, 205 of them

  Scenario: The node running a takeover is killed while it brings a node up: the next claim holds every event, and fences the first
    Given a 3-node cluster with 1 MiB segments
    When agent "first" takes stream "session-11" over through node 1
    And node 2 is stopped
    And agent "first" appends 300 events of 4 KiB to stream "session-11"
    And node 2 is started
    And node 0 is killed while agent "second" takes stream "session-11" over through it
    And agent "second" takes stream "session-11" over through node 1
    Then agent "second" reads every acknowledged event of stream "session-11" at its number, 300 of them
    And agent "first"'s next append to stream "session-11" is refused, as another owner took over

  @agents @fork
  Scenario: The node running a fork is killed while it copies: asked again through another node, the fork goes on to the same stream
    Given a 3-node cluster with 1 MiB segments
    When agent "writer" takes stream "big" over
    And agent "writer" appends 1600 events of 4 KiB to stream "big"
    And node 0 is killed while a client forks stream "big" at 1500 to stream "copy" through it
    And a client forks stream "big" at 1500 to stream "copy" through node 1
    Then a reader of stream "copy" reads the first 1500 events of stream "big" and the fork event

  Scenario: An owner's event of 5 MiB, past what a batch in JSON held, is stored whole and read back
    Given a 3-node cluster with 8 MiB segments
    When agent "first" takes stream "session-12" over
    And agent "first" appends 1 events of 5120 KiB to stream "session-12"
    Then agent "first" reads every acknowledged event of stream "session-12" at its number, 1 of them
