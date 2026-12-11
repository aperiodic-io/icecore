@agents @community
Feature: Appendable messages
  A producer begins one event before it knows its end (an LLM's answer), appends to it as it
  is written, and commits or aborts it. The parts are ordinary events of its writer log: a
  reader of whole events gets the message once, at its commit, and a reader of deltas gets
  each part as it arrives.

  Scenario: A message appended across its node's restart reads as its deltas while it is written and whole once committed
    Given a 1-node cluster with 8 MiB segments
    When the SDK begins message "answer" in stream "chat-1" and appends 3 parts
    Then a whole SDK reader sees nothing in stream "chat-1"
    And a delta SDK reader sees the message's parts in stream "chat-1", open
    When node 0 is killed and restarted
    And the SDK appends 2 parts to its message and commits it
    Then a whole SDK reader sees the message once in stream "chat-1", with event "after"
    And a delta SDK reader sees the message's parts in stream "chat-1", committed

  Scenario: An aborted message is never read whole
    Given a 1-node cluster with 8 MiB segments
    When the SDK begins message "draft" in stream "chat-2" and appends 3 parts
    And the SDK aborts its message
    Then a whole SDK reader sees nothing in stream "chat-2", with event "after"
    And a delta SDK reader sees the message's parts in stream "chat-2", aborted
