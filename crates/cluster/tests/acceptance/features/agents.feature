@agents @community
Feature: Agent conventions of the Rust SDK: mailboxes, request/reply, sessions and checkpoints
  An agent's mailbox is a stream of its own, `<tenant>/agents/<id>/inbox`, read through the
  agent's reader group, so what is sent while the agent is away waits for it. A request names
  a correlation id and the stream its reply goes to, and the requester takes the reply with
  that id. A session is two streams, input and output, each followed from a cursor. An agent
  checkpoints its input's cursor on a compacted stream, and once restarted goes on from the
  newest checkpoint: nothing read twice, nothing passed over.

  Background:
    Given a 1-node cluster with 1 MiB segments, where stream "acme/agents/checkpoints" is compacted

  Scenario: Messages sent to an agent while it is offline are read when it is back, each once, across a node restart
    When 2 messages are sent to the mailbox of agent "a1" of tenant "acme"
    And agent "a1" of tenant "acme" reads its mailbox, commits and goes offline
    And node 0 is killed and restarted
    And 3 messages are sent to the mailbox of agent "a1" of tenant "acme"
    Then agent "a1" of tenant "acme" reads its mailbox again and takes the 3 messages sent while it was away, in order

  Scenario: A request's reply is matched by its correlation id among other replies
    When a requester sends request "r-2" to agent "a2" of tenant "acme", its reply to stream "acme/agents/req-1/replies"
    And agent "a2" of tenant "acme" answers a request "r-1" and then every request in its mailbox
    Then the requester takes the reply to "r-2" from stream "acme/agents/req-1/replies"

  Scenario: An agent restarted from its newest checkpoint goes on from where it was
    When a client sends 2 requests on the input of session "s1" of tenant "acme"
    And the agent of session "s1" of tenant "acme" answers what is new and checkpoints
    And a client sends 1 request on the input of session "s1" of tenant "acme"
    And the agent of session "s1" of tenant "acme" answers what is new, checkpoints and crashes
    And a client sends 2 requests on the input of session "s1" of tenant "acme"
    And node 0 is killed and restarted
    And the agent of session "s1" of tenant "acme" answers what is new
    Then the agent of session "s1" answered each of the 5 requests once, in order
    And the output of session "s1" of tenant "acme" holds an answer to each of the 5 requests, once and in order
