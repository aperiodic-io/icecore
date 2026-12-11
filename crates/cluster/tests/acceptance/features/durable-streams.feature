@agents @durable @http @enterprise
Feature: A client of the Durable Streams protocol reads and writes through the gateway
  The service's gateway serves the Durable Streams protocol (PROTOCOL.md, "DRAFT v1.0") at
  `/v1/stream/{name}`, the name under the tenant's prefix. Each stream is an owned stream whose
  owner the gateway holds, so a client's appends are acknowledged once a majority of the
  stream's nodes hold them, and an offset is the event's sequence number. A producer's batch is
  stored once however often it is sent, and a live reader (a long poll, or server-sent events)
  is told of each append as it is stored.

  Scenario: A stream created, appended to and read through a node killed
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" creates durable stream "chat" with content type "text/plain"
    And tenant "acme" appends "hello" to durable stream "chat"
    And node 1 is stopped
    And tenant "acme" appends " world" to durable stream "chat"
    Then tenant "acme" reads "hello world" from durable stream "chat"
    When node 1 is started
    And node 0 is killed and restarted
    And tenant "acme" appends "!" to durable stream "chat"
    Then tenant "acme" reads "hello world!" from durable stream "chat"

  Scenario: A read from an offset inside a batch reads from there
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" creates durable stream "notes" with content type "text/plain" holding "first"
    And tenant "acme" appends " second" to durable stream "notes"
    Then tenant "acme" reads "first second" from durable stream "notes" at offset 1

  Scenario: A fork reads its source's messages, then its own, after the source is deleted and a node killed
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" creates durable stream "draft" with content type "text/plain"
    And tenant "acme" appends "v1" to durable stream "draft"
    And tenant "acme" forks durable stream "draft" to "branch"
    And tenant "acme" appends " in the source" to durable stream "draft"
    And tenant "acme" appends " in the fork" to durable stream "branch"
    And tenant "acme" deletes durable stream "draft"
    And node 0 is killed and restarted
    Then tenant "acme" reads "v1 in the fork" from durable stream "branch"

  Scenario: A producer's retry through a restarted gateway is stored once
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" creates durable stream "jobs" with content type "text/plain"
    Then producer "p" of tenant "acme" sending batch 0 of epoch 0, "a", to durable stream "jobs" is answered 200
    And producer "p" of tenant "acme" sending batch 1 of epoch 0, "b", to durable stream "jobs" is answered 200
    When the gateway is killed and restarted
    Then producer "p" of tenant "acme" sending batch 1 of epoch 0, "b", to durable stream "jobs" is answered 204
    And producer "p" of tenant "acme" sending batch 2 of epoch 0, "c", to durable stream "jobs" is answered 200
    And tenant "acme" reads "abc" from durable stream "jobs"

  Scenario: A long poll at the tail is woken by an append
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" creates durable stream "live" with content type "text/plain"
    And tenant "acme" long-polls durable stream "live" from its tail
    And tenant "acme" appends "news" to durable stream "live"
    Then the long poll is answered 200 with "news" within 10 seconds

  Scenario: An SSE reader resumes from its last offset after the gateway restarts
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" creates durable stream "feed" with content type "text/plain"
    And tenant "acme" appends "one" to durable stream "feed"
    And tenant "acme" follows durable stream "feed" over SSE from its start
    Then the SSE reader reads "one" within 10 seconds
    When the gateway is killed and restarted
    And tenant "acme" appends "two" to durable stream "feed"
    And the SSE reader follows durable stream "feed" again from the last offset it was given
    Then the SSE reader reads "two" within 10 seconds, and not "one" again
