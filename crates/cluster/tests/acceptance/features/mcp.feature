@agents @mcp @http @enterprise
Feature: Agents reach their streams over MCP
  The service's gateway serves its HTTP door's streams to agents at `POST /mcp`, the Model
  Context Protocol's endpoint, under the tenant's token. An agent of the 2026-07-28 revision
  calls the tools with no session: `append`, `read`, `wait`, `list_streams`, `claim` and
  `append_owned`, each the door's own request, and reads a stream as the resource
  `icecore://streams/{name}`. An agent of the 2025-11-25 revision initializes first, and is
  given no session either.

  Scenario: Two agents exchange messages through the tools while a node is killed, each message once and in order
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When agent "alice" sends 3 messages to agent "bob" over MCP as tenant "acme"
    And agent "bob" waits for its messages over MCP and answers each
    And node 1 is killed
    And agent "alice" sends 3 messages to agent "bob" over MCP as tenant "acme"
    And agent "bob" waits for its messages over MCP and answers each
    Then agent "alice" reads 6 answers over MCP, each once and in order
    And agent "alice" lists streams "acme/agents/alice" and "acme/agents/bob" over MCP
    And agent "alice" reads the resource "icecore://streams/acme/agents/bob" and finds 6 messages
    And agent "alice"'s digest of stream "acme/agents/bob" over MCP is the gateway's digest of it

  Scenario: A wait with nothing new ends at its bound and gives the position to wait from
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    Then agent "bob"'s wait over MCP for 1000 ms finds nothing and gives a position

  Scenario: A client of the legacy revision initializes, is given no session, and calls the tools
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    Then a legacy MCP client initializes as tenant "acme" with revision "2025-11-25" and is given no session
    And a legacy MCP client's notification "notifications/initialized" is answered 202
    And a legacy MCP client's ping is answered
    And a legacy MCP client lists the tools "append, read, wait, list_streams, claim, append_owned, digest, fork"

  Scenario: An agent owns a stream through the tools, and a second claim fences the first
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When agent "first" claims stream "acme/owned-1" over MCP and appends 3 events as its owner
    And node 2 is killed
    And agent "second" claims stream "acme/owned-1" over MCP and appends 2 events as its owner
    And agent "second" forks stream "acme/owned-1" at 4 to "acme/owned-1-b" over MCP and appends to the fork as its owner
    Then agent "first"'s next owned append over MCP is the tool's error, saying code "fenced"

  Scenario: The endpoint refuses what is not a request it serves
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    Then an MCP request whose Mcp-Name header is not its tool's is answered 400 with error -32020
    And an MCP request of revision "1900-01-01" is answered 400 with error -32022, naming revision "2026-07-28"
    And an MCP request with no token is answered 401
    And an MCP request from origin "https://evil.example" is answered 403
    And a GET of the MCP endpoint is answered 405
    And a DELETE of the MCP endpoint is answered 405

  Scenario: An origin the operator allows is served
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/", allowing origin "https://agents.acme.example"
    Then an MCP request from origin "https://agents.acme.example" is answered 200
    And an MCP request from origin "https://evil.example" is answered 403

  Scenario: An agent's task survives its connection and the gateway killed mid-task, with the official SDK
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When an agent with the official MCP SDK starts "wait" on stream "acme/tasks-1" for 3000 ms as a task, keeps its reference and goes
    And the gateway is killed and restarted
    And agent "bob" sends 1 message to stream "acme/tasks-1" over MCP as tenant "acme"
    Then the agent with the official MCP SDK resumes the task from its reference and it completed with that message

  Scenario: A cancel racing completion ends a task one way, with a node down
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When node 1 is killed
    And an agent that declares tasks starts "wait" on stream "acme/tasks-2" for 20000 ms as a task
    And the agent cancels its task
    And agent "bob" sends 1 message to stream "acme/tasks-2" over MCP as tenant "acme"
    Then the agent's task is "cancelled", and still is a second later
    When an agent that declares tasks starts "wait" on stream "acme/tasks-3" for 20000 ms as a task
    And agent "bob" sends 1 message to stream "acme/tasks-3" over MCP as tenant "acme"
    Then the agent's task is "completed", and still is a second later
    When the agent cancels its task
    Then the agent's task is "completed", and still is a second later

  Scenario: A client that does not declare tasks gets the tool's answer, and no task
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    Then a client that does not declare tasks gets the answer of "wait" on stream "acme/tasks-4" for 100 ms itself
    And a client that does not declare tasks is answered -32021 to "tasks/get"
