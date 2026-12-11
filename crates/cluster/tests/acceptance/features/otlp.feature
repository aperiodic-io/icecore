@agents @otlp @enterprise
Feature: An agent's GenAI traces, exported over OTLP/HTTP, fill its conversation's stream
  An agent instrumented with OpenTelemetry exports its spans to the gateway's `/v1/traces`,
  as it would to any collector, with its tenant's token. A span with a
  `gen_ai.conversation.id` is stored in that conversation's stream under the tenant's prefix,
  a span of no conversation in its trace's (`traces/<trace id>`), each as JSON with all it was
  sent: its GenAI fields, every other attribute, its events and links, and its messages as one
  list in and one out. Log records exported to `/v1/logs` are stored in their trace's stream
  (their conversation's, if they name one themselves), with the trace and span ids that join
  them to their span. An exporter retries what it was told to, and what it did not hear
  back about: no span or log record is stored twice.

  Scenario: The OpenTelemetry Python SDK fills a conversation's stream through a node's death, each span once
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When the OpenTelemetry Python SDK exports 200 GenAI spans of conversation "chat-1" as tenant "acme" through a network that loses every 4th answer, and the node the gateway writes stream "acme/chat-1" to first is killed while it does
    Then stream "acme/chat-1" holds each of the exporter's spans once as tenant "acme", with its GenAI fields, every other attribute and its messages
    And the network lost at least one of the gateway's answers, which the exporter sent again
    And the exporter's span of no conversation is in its trace's stream under "acme/" as tenant "acme"
    When the killed node is started
    Then stream "acme/chat-1" holds each of the exporter's spans once as tenant "acme", with its GenAI fields, every other attribute and its messages

  Scenario: A call's span, with every attribute, its event and link, and its log record are each stored once, its messages one list in and one out
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When the OpenTelemetry Python SDK exports a GenAI span of conversation "chat-2" with more attributes, an event and a link, and a log record of its reply, as tenant "acme" through a network that loses every 2nd answer
    Then stream "acme/chat-2" holds the exporter's span once as tenant "acme", with every attribute it was sent, its event and link, and its messages in and out
    And the exporter's log record is in its trace's stream under "acme/" once as tenant "acme", found by its span's id, with its reply as a message out
    And the network lost at least one of the gateway's answers, which the exporter sent again

  Scenario: Claude Code's events and spans of one session fill that session's stream, each once
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When Claude Code exports session "cc-1"'s prompt event of no trace, its API request event and its interaction span as tenant "acme", and exports them all again
    Then stream "acme/cc-1" holds Claude Code's prompt event, its API request event and its interaction span, each once, as tenant "acme"
