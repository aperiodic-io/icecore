@agents @clients @enterprise
Feature: A tenant's SDKs and its CLI at the service's gateway
  A tenant holds a key and nothing else of the service. With it the TypeScript SDK, the
  Python SDK and the `icecore` command each append a session through the service's gateway,
  read it back whole, and follow it as it grows. A tail whose gateway dies goes on from where
  it was when there is one again. A key that is revoked is refused as each client's own
  error. Where each is told its append is stored is where it is read. An SDK that encodes
  its session sends what each request adds, and a retry of it stores nothing twice. Each SDK
  owns a stream through the gateway, and is told by its own error when a newer claim fenced it
  or when the gateway asks it to claim again. A chat the TypeScript SDK streams through its
  resumable-stream module outlives its producer's process: another process resumes it whole,
  and a third stops it. A Rust agent answers the TypeScript and Python SDKs' requests, each
  taken by its correlation id, through a duplicate reply, a requester's restart and a wait
  that hears nothing; a stream under agents/ that an older gateway wrote encoded is refused,
  never garbled. The quickstart's commands are run as it prints them.

  Background:
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    And the service's gateway with no tenant's token of its own
    When the operator creates tenant "acme" and issues it key "k1"

  Scenario: A session appended by each client is read back whole by another
    When the TypeScript SDK appends a session of 6 requests to stream "acme/by-typescript" with key "k1"
    Then the Python SDK reads the session's requests from stream "acme/by-typescript" with key "k1", each whole
    When the Python SDK appends a session of 6 requests to stream "acme/by-python" with key "k1"
    Then the CLI reads the session's requests from stream "acme/by-python" with key "k1", each whole
    When the CLI appends a session of 6 requests to stream "acme/by-cli" with key "k1"
    Then the TypeScript SDK reads the session's requests from stream "acme/by-cli" with key "k1", each whole
    And the TypeScript SDK, the Python SDK and the CLI each list the tenant's 3 streams with key "k1"

  Scenario: A session each SDK encodes and sends twice is stored once and read whole by another client
    When the TypeScript SDK encodes a session of 6 requests to stream "acme/coded-typescript" with key "k1", sending each twice
    Then the CLI reads the session's requests from stream "acme/coded-typescript" with key "k1", each whole
    When the Python SDK encodes a session of 6 requests to stream "acme/coded-python" with key "k1", sending each twice
    Then the TypeScript SDK reads the session's requests from stream "acme/coded-python" with key "k1", each whole

  Scenario: Each client is told where its append is stored, to the nanosecond of its epoch
    Then a request each client appends to stream "acme/places" with key "k1" is read by the CLI at the writer, epoch and sequence that client was told

  Scenario: A tail by each client goes on across a gateway that is killed, with no request lost or given twice
    When the TypeScript SDK, the Python SDK and the CLI each tail stream "acme/session-1" with key "k1"
    And the CLI appends the first 4 of a session of 8 requests to stream "acme/session-1" with key "k1"
    Then each tail has given the session's first 4 requests, each once and in order
    When the gateway is killed and restarted
    And the CLI appends the last 4 of a session of 8 requests to stream "acme/session-1" with key "k1"
    Then each tail has given the session's first 8 requests, each once and in order

  Scenario: A revoked key is refused as each client's own error, a tail that was open included
    When the TypeScript SDK, the Python SDK and the CLI each tail stream "acme/session-1" with key "k1"
    And the CLI appends the first 2 of a session of 2 requests to stream "acme/session-1" with key "k1"
    Then each tail has given the session's first 2 requests, each once and in order
    When the operator revokes key "k1" of tenant "acme"
    Then each tail ends with its client's error for a key that is not taken within 60 seconds
    And the TypeScript SDK, the Python SDK and the CLI are each refused an append to stream "acme/session-1" with key "k1", with that error

  Scenario: A client's live reads over HTTP end within 30 seconds of its key's revocation: a tail, a Durable Streams SSE read and an A2A stream
    When a client with no SDK tails stream "acme/live", follows durable stream "live" over SSE and streams a task of agent "acme/a2a/echo" over A2A, each with key "k1"
    And the operator revokes key "k1" of tenant "acme"
    Then each of the client's live reads ends within 30 seconds, the tail and the A2A stream saying the key is not taken

  Scenario: Each SDK owns a stream in turn: a newer claim fences the one before, and a restarted gateway asks for a claim again
    When the TypeScript SDK claims stream "acme/owned" with key "k1" and appends 3 requests
    And the Python SDK claims stream "acme/owned" with key "k1" and appends 2 encoded requests
    Then the TypeScript SDK's claim of stream "acme/owned" is refused an append with key "k1", as fenced by the Python SDK's claim
    When the gateway is killed and restarted
    Then the Python SDK's claim of stream "acme/owned" is refused an append with key "k1", as one to claim again
    When the TypeScript SDK claims stream "acme/owned" with key "k1" and appends 1 request

  Scenario: Two replicas of an agent race on one session: each step is recorded once, and the zombie is fenced at its next step
    An agent's journal claims its session and records each tool call's result once. A replica
    that claims the session later (the agent resumed elsewhere while the first still runs)
    returns what is recorded without running it, and the replica it superseded is refused
    at its next step: its tool may have run, and its result is not recorded.
    When replica "a" of an agent, by the TypeScript SDK, takes session "acme/agent-1" with key "k1" and runs steps "fetch" and "plan"
    And replica "b" of the agent, by the Python SDK, takes session "acme/agent-1" with key "k1" and runs steps "fetch", "plan" and "act"
    Then replica "a" is refused its step "act" as fenced by replica "b"'s claim, its tool having run
    And replica "b" was given replica "a"'s results for steps "fetch" and "plan" without running them
    And session "acme/agent-1" records steps "fetch", "plan" and "act" once each, "act" as replica "b"'s

  Scenario: An OpenAI Agents SDK agent's conversation is kept in its Icecore session: another process runs on with the whole history after the first is killed
    An agent of the OpenAI Agents SDK keeps its history in a IcecoreSession: a stream a session.
    Its model here answers with how many items of history it was given.
    When agent "a", an OpenAI Agents SDK Runner on a Icecore session, runs turns "hi" and "plan" in session "acme/chat-1" with key "k1"
    Then agent "a" was answered "heard 3: plan"
    When agent "a"'s process is killed
    And node 2 is stopped
    And agent "b", an OpenAI Agents SDK Runner on a Icecore session, runs turn "go on" in session "acme/chat-1" with key "k1"
    Then agent "b" was answered "heard 5: go on"

  Scenario: Two processes of an OpenAI Agents SDK agent on one Icecore session: the one superseded is refused its next turn, and nothing of it is kept
    When agent "a", an OpenAI Agents SDK Runner on a Icecore session, runs turn "hi" in session "acme/chat-2" with key "k1"
    And agent "b", an OpenAI Agents SDK Runner on a Icecore session, runs turn "take over" in session "acme/chat-2" with key "k1"
    Then agent "a" is refused its turn "late" as fenced by agent "b"'s session
    When agent "b", an OpenAI Agents SDK Runner on a Icecore session, runs turn "next" in session "acme/chat-2" with key "k1"
    Then agent "b" was answered "heard 5: next"

  Scenario: A transcript view reads an OpenAI Agents SDK agent's Icecore session mid-turn and fences no one
    When agent "a", an OpenAI Agents SDK Runner on a Icecore session, runs turn "hi" in session "acme/chat-3" with key "k1"
    And agent "a" starts turn "hold: plan", its model waiting
    Then a transcript view of session "acme/chat-3" with key "k1" begins with turn "hi"
    When agent "a"'s model answers
    Then agent "a" was answered "heard 3: hold: plan"

  Scenario: The quickstart's commands do what it says
    Then every command of the quickstart runs as it is printed, with key "k1"

  Scenario: A chat the TypeScript SDK streams through resumable-stream is resumed whole by another process after its producer is killed, and stopped
    When the TypeScript SDK streams chat "c1" through resumable-stream with key "k1", and its process is killed after 5 chunks
    And node 2 is stopped
    Then another process resumes chat "c1" with key "k1" from character 4, and once a third stops it has every chunk streamed, in order, past 5
    And the TypeScript SDK says chat "c1" has ended, with key "k1"

  Scenario: A Rust agent answers a request of the TypeScript SDK and one of the Python SDK, each taken by its correlation id, with a node down
    When the TypeScript SDK sends request "r-ts" with body "2+2 é" to stream "acme/agents/a1/inbox", its reply to stream "acme/agents/ts/replies", with key "k1"
    And the Python SDK sends request "r-py" with body "3+3 🌍" to stream "acme/agents/a1/inbox", its reply to stream "acme/agents/py/replies", with key "k1"
    And node 2 is stopped
    And the Rust agent "a1" of tenant "acme" answers every request in its mailbox
    Then the TypeScript SDK takes the reply to "r-ts" from stream "acme/agents/ts/replies" with key "k1"
    And the Python SDK takes the reply to "r-py" from stream "acme/agents/py/replies" with key "k1"

  Scenario: A Rust agent killed between its reply and its commit answers again, and the requester takes each reply once, by its id
    When the TypeScript SDK sends request "r-1" with body "one" to stream "acme/agents/a2/inbox", its reply to stream "acme/agents/dup/replies", with key "k1"
    And the Rust agent "a2" of tenant "acme" answers every request in its mailbox, and is killed before its commit
    And the Rust agent "a2" of tenant "acme" answers every request in its mailbox
    And the Python SDK sends request "r-2" with body "two" to stream "acme/agents/a2/inbox", its reply to stream "acme/agents/dup/replies", with key "k1"
    And the Rust agent "a2" of tenant "acme" answers every request in its mailbox
    Then the TypeScript SDK takes the reply to "r-1" from stream "acme/agents/dup/replies" with key "k1" from the position saved with "r-1"
    And the Python SDK takes the reply to "r-2" from stream "acme/agents/dup/replies" with key "k1" from the position saved with "r-1"

  Scenario: A requester restarted mid-wait takes the reply that came while it was down, and one that hears none is told so
    When the Python SDK sends request "r-3" with body "ping" to stream "acme/agents/a3/inbox", its reply to stream "acme/agents/restart/replies", with key "k1"
    And the Python SDK's wait for the reply to "r-3" from stream "acme/agents/restart/replies" with key "k1" is killed after 500 ms
    And the Rust agent "a3" of tenant "acme" answers every request in its mailbox
    Then the TypeScript SDK takes the reply to "r-3" from stream "acme/agents/restart/replies" with key "k1" from the position saved with "r-3"
    When the TypeScript SDK sends request "r-4" with body "anyone?" to stream "acme/agents/nobody/inbox", its reply to stream "acme/agents/none/replies", with key "k1"
    Then the Python SDK's wait for the reply to "r-4" from stream "acme/agents/none/replies" with key "k1" ends with none within 1000 ms

  Scenario: A stream under agents/ that an older gateway wrote encoded is refused to its readers, never given as garbled bytes
    When an older gateway wrote 2 encoded events to stream "acme/agents/old/inbox"
    Then a read and a tail of stream "acme/agents/old/inbox" over HTTP with key "k1" are refused, saying it holds encoded events, and give none of their bytes
