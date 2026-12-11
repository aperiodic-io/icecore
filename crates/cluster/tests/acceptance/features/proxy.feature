@agents @proxy @http @enterprise
Feature: The gateway records an agent's model calls, and replays them
  A tenant points its agent's model client at the gateway's proxy
  (`ANTHROPIC_BASE_URL=http://gateway/v1/proxy/anthropic`), with its Icecore key in
  `Icecore-Key` and the session's stream in `Icecore-Session`. The gateway forwards each call to
  the model provider with the provider's own headers, streams the answer back as it comes,
  and records the request and the answer in the session's stream. With `Icecore-Replay` it
  answers a call from a recording instead, and refuses a call that is not the one recorded.

  Scenario Outline: A streamed answer reaches the agent byte for byte as it comes, and is recorded whole
    Given a 3-node cluster with 1 MiB segments
    And a model provider "<upstream>" that streams 5 events
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme"'s agent calls "<upstream>" through the proxy in session "acme/session-1", reading each event before the provider sends the next
    Then the agent got the provider's answer byte for byte
    And the provider was sent the agent's own headers, and none of Icecore's
    And stream "acme/session-1" holds the request and the whole answer, with its request id

    Examples:
      | upstream  |
      | anthropic |
      | openai    |

  Scenario: The gateway killed mid-answer keeps what it recorded
    Given a 3-node cluster with 1 MiB segments
    And a model provider "anthropic" that streams 5 events
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme"'s agent calls "anthropic" through the proxy in session "acme/session-2", and the provider holds after 3 events
    And stream "acme/session-2" holds the request and the answer's first 3 events
    And the gateway is killed and restarted
    Then stream "acme/session-2" holds the request and the answer's first 3 events, unfinished

  Scenario: An agent that goes away mid-answer leaves the answer recorded whole
    Given a 3-node cluster with 1 MiB segments
    And a model provider "anthropic" that streams 5 events
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme"'s agent calls "anthropic" through the proxy in session "acme/session-3", and goes away after 2 events
    Then stream "acme/session-3" holds the request and the whole answer, with its request id

  Scenario: A replay answers each call from the recording, and refuses a call that differs
    Given a 3-node cluster with 1 MiB segments
    And a model provider "anthropic" that streams 5 events
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme"'s agent calls "anthropic" through the proxy in session "acme/recorded" 2 times, each call longer than the last
    And stream "acme/recorded" holds 2 calls, each answered whole
    And the gateway is killed and restarted
    And tenant "acme"'s agent makes the same 2 calls replaying session "acme/recorded" as session "acme/replay-1"
    Then the agent got each recorded answer byte for byte, and the provider was called 2 times in all
    And a call replaying session "acme/recorded" as session "acme/replay-2" that is not the first call recorded is answered 409, saying code "replay_mismatch"

  Scenario: Time travel replays a session's first calls with the provider down, then records the rest live, across a gateway's restart
    Given a 3-node cluster with 1 MiB segments
    And a model provider "anthropic" that streams 5 events
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme"'s agent calls "anthropic" through the proxy in session "acme/recorded" 3 times, each call longer than the last
    And stream "acme/recorded" holds 3 calls, each answered whole
    And tenant "acme"'s agent replays session "acme/recorded" up to call 2 as session "acme/fork" with the provider down
    And the gateway is killed and restarted
    And tenant "acme"'s agent makes a new call in that time travel with the provider up
    Then the agent got the first 2 recorded answers, and the provider's answer to the new call
    And stream "acme/fork" holds 3 calls, each answered whole
    And replaying session "acme/fork" with the provider down answers the 2 recorded calls and the new one
    And a second run of that time travel is answered 409, saying code "replay_mismatch", and records nothing

  Scenario: The gateway refuses to start with an upstream that is no base URL
    Given a 3-node cluster with 1 MiB segments
    When the operator starts the service's gateway with upstream "anthropic" at "https://user:key@api.anthropic.com"
    Then the gateway refuses to start, saying "proxy_upstreams.anthropic", and nothing listens on its HTTP port

  Scenario: A call reaches nothing above its upstream's path, and the provider's cookies stay behind
    An upstream's base may name a path; a call that spells its way above it, however it
    spells `..`, goes nowhere. The provider's cookies and CORS headers would be the gateway's
    origin's, and the agent gets none of them.
    Given a 3-node cluster with 1 MiB segments
    And a model provider "anthropic" under path "/scoped/v1" that streams 5 events
    And the service's gateway where tenant "acme" holds a token for "acme/"
    Then tenant "acme"'s agent calling "anthropic" through the proxy in session "acme/up" at "/../../.." is answered 400, and the provider is called no time
    And tenant "acme"'s agent calling "anthropic" through the proxy in session "acme/up" at "/%2e%2e/%2E%2e" is answered 400, and the provider is called no time
    When tenant "acme"'s agent calls "anthropic" through the proxy in session "acme/session-9", reading each event before the provider sends the next
    Then the provider was sent the call under "/scoped/v1", and the agent got none of its cookies and CORS headers
