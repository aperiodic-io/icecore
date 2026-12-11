@agents @export @http @enterprise
Feature: A tenant exports its sessions as rows for eval tools
  An eval tool reads a session as rows, not as a stream. The tenant runs `icecore export` (the
  HTTP door's `/v1/streams/{stream}/export`) and gets JSON Lines: a row an event, with its
  stream, writer, epoch, sequence, event time and body (the JSON itself where the body is
  JSON), or, for a session the proxy recorded, a row a model call. An export holds every
  event acknowledged before it began, and it ends, while a writer goes on appending and with
  a node down.

  Scenario: An export taken while a writer appends and a node is down holds every event acknowledged before it
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When a client with no SDK posts a session of 30 requests to stream "acme/session-1" as tenant "acme"
    And node 2 is killed
    And tenant "acme" exports stream "acme/session-1" with the CLI while a writer appends 30 more requests to it
    Then the export holds the session's first 30 requests in order, each once, and after them only the requests appended next

  Scenario: A session the proxy recorded exports a row a call, with a node down
    Given a 3-node cluster with 1 MiB segments
    And a model provider "anthropic" that streams 5 events
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme"'s agent calls "anthropic" through the proxy in session "acme/session-2" 3 times, each call longer than the last
    And node 2 is killed
    Then tenant "acme" exporting stream "acme/session-2" as calls with the CLI gets a row a call, each with its request's messages and its answer's text
