@agents @a2a @http @enterprise
Feature: Agents call an agent over A2A, and its tasks are streams
  The service's gateway serves an agent at `/a2a/<agent>`, the Agent2Agent protocol's
  JSON-RPC endpoint (1.0), under the tenant's token: `<agent>` is a prefix the token writes,
  and its card is at `/a2a/<agent>/.well-known/agent-card.json`. A message makes a task, whose
  state and history are a stream of the agent's, and is queued in the agent's inbox stream.
  The agent's worker reads the inbox as any stream and writes the task with
  `icecore.UpdateTask`: a status, or an artifact. A caller reads the task, or streams its
  updates, from any gateway, before and after a gateway restarts.

  Scenario: The A2A Python SDK streams a task through a gateway restart, resubscribes, and reads it whole
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When the A2A Python SDK streams message "m-stream" to agent "acme/a2a/echo" as tenant "acme" while the agent's worker works its task, and the gateway is killed and restarted mid-stream
    Then the SDK heard the task and its updates up to the restart, then the task as it stood and the rest, each once and in order
    And the SDK read the task completed, with its artifact whole and its message

  Scenario: A message the A2A Python SDK sends again after its answer was lost is one task, queued again
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When the A2A Python SDK sends message "m-lossy" to agent "acme/a2a/echo" as tenant "acme" through a network that loses every 2nd answer, until it is answered
    Then agent "acme/a2a/echo" holds one task, of message "m-lossy", queued for its worker once for each time the SDK sent it

  Scenario: A task canceled while its worker works, with a node down, ends canceled and takes no later update
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When the A2A Python SDK sends message "m-cancel" to agent "acme/a2a/echo" as tenant "acme"
    And the worker of agent "acme/a2a/echo" takes its task and marks it working as tenant "acme"
    And node 1 is killed
    And the A2A Python SDK cancels the task as tenant "acme"
    Then the worker's update completing the task is refused as tenant "acme": the task is canceled
    When the killed node is started
    Then the A2A Python SDK reads the task canceled as tenant "acme"

  Scenario: A client's key sends, reads and cancels its task, but reads no inbox and writes no update
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenants "acme" and "client" hold tokens for "acme/" and "acme/a2a/echo/tasks/"
    When the A2A Python SDK sends message "m-client" to agent "acme/a2a/echo" as tenant "client"
    Then tenant "client" reads nothing of agent "acme/a2a/echo"'s inbox, and its update completing the task is refused
    When the worker of agent "acme/a2a/echo" takes its task and marks it working as tenant "acme"
    And the A2A Python SDK cancels the task as tenant "client"
    Then the A2A Python SDK reads the task canceled as tenant "client"

  Scenario: Another tenant's cancel of a task says nothing of it, before or after it ends
    A task's id is its message's digest, which another tenant may guess: its cancel is refused
    as one of a task that does not exist, whatever the task's state.
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenants "acme" and "bolt" hold tokens for "acme/" and "bolt/"
    When the A2A Python SDK sends message "m-other" to agent "acme/a2a/echo" as tenant "acme"
    And the worker of agent "acme/a2a/echo" takes its task and marks it working as tenant "acme"
    Then tenant "bolt"'s cancel of the task is refused as one of no task, before and after the worker completes it as tenant "acme"

  Scenario: A request over the bound is refused as an A2A request, before its body is sent
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    Then a request of 17 MiB to agent "acme/a2a/echo" as tenant "acme" is refused 413: an A2A request is at most 16777216 bytes

  Scenario: An agent's card names the gateway's public URL, whatever Host a client sends
    A gateway behind a TLS terminator or a proxy that rewrites the Host is given the URL its
    clients reach it at; one with none names a Host only if it is a host and a port alone.
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/", reached at "https://gw.example.com"
    Then the card of agent "acme/a2a/echo" read as tenant "acme" with Host "evil.example" names "https://gw.example.com/a2a/acme/a2a/echo"

  Scenario: A gateway with no public URL names a Host in a card only if it is a host and a port
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    Then the card of agent "acme/a2a/echo" read as tenant "acme" with Host "gw.example.com:8443" names "http://gw.example.com:8443/a2a/acme/a2a/echo"
    And the card of agent "acme/a2a/echo" read as tenant "acme" with Host "u@evil.example" is refused 400

