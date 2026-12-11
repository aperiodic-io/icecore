@agents @agui @http @enterprise
Feature: An agent's AG-UI thread, stored, replayed on any device, and steered
  An agent posts its AG-UI events (RUN_STARTED, TEXT_MESSAGE_*, TOOL_CALL_*, STATE_*,
  RUN_FINISHED, ...) to a thread through the service's gateway. The thread is an owned stream
  of the tenant's, `<prefix>agui/<thread>`. Any device reads it as AG-UI's server-sent events,
  from its start or an offset, and live; a device that drops reconnects with its last id and
  reads on from there. A device steers the running agent by posting input (user messages, and
  interrupts resolved) into the thread, which the agent follows as it follows the thread.

  Scenario: An agent's run is replayed on any device from its start, with a node down
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/", giving share links and answering pages from "https://app.example"
    When the agent of tenant "acme" posts a run of 2 text messages to thread "t1"
    And node 2 is stopped
    Then a device of tenant "acme" reads thread "t1" from its start and gets each event the agent posted, in order
    And a device of tenant "acme" reads thread "t1" from offset 3 and gets each event the agent posted from there, in order

  Scenario: A device that drops resumes from its last id through the gateway's restart, with no gap and no duplicate
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/", giving share links and answering pages from "https://app.example"
    When device "phone" of tenant "acme" follows thread "t1"
    And the agent of tenant "acme" posts a run of 1 text messages to thread "t1"
    Then device "phone" has each event of thread "t1" once, in order
    When the gateway is killed and restarted
    And the agent of tenant "acme" posts a run of 2 text messages to thread "t1"
    And device "phone" reconnects with the last id it got
    Then device "phone" has each event of thread "t1" once, in order

  Scenario: An agent's post retried after its answer was lost is stored once, across the gateway's restart
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/", giving share links and answering pages from "https://app.example"
    When the agent of tenant "acme" posts a run of 1 text messages to thread "t1" at offset 0
    And the gateway is killed and restarted
    Then the agent's post again at offset 0 is refused 409, saying the thread's next offset is 5
    And a device of tenant "acme" reads thread "t1" from its start and gets each event the agent posted, in order

  Scenario: A device steers the running agent, which reads the input across its own reconnect
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/", giving share links and answering pages from "https://app.example"
    When agent "agent" of tenant "acme" follows the input of thread "t1"
    And a device of tenant "acme" posts the user message "use metric units" into thread "t1"
    Then agent "agent" has each input of thread "t1" once, in order
    When agent "agent" drops
    And a device of tenant "acme" resolves interrupt "approve-1" in thread "t1"
    And agent "agent" reconnects with the last id it got
    Then agent "agent" has each input of thread "t1" once, in order

  Scenario: A share link follows a thread from a page, and reads nothing else of it
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/", giving share links and answering pages from "https://app.example"
    When tenant "acme" shares stream "acme/agui/t1" for 3600 seconds as link "l"
    And a page from "https://app.example" follows thread "t1" with link "l"
    And the agent of tenant "acme" posts a run of 1 text messages to thread "t1"
    Then the page has each event of thread "t1" once, in order, and the gateway allowed its origin
    And link "l" is refused 403 reading the input of thread "t1"
    And link "l" is refused 403 reading thread "t2"
    And link "l" is refused 403 posting to thread "t1"

  Scenario: A post with an event lacking its type's field is refused whole; an event of a later AG-UI's type is stored
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/", giving share links and answering pages from "https://app.example"
    When the agent of tenant "acme" posts a run of 1 text messages to thread "t1"
    Then the agent's post of a "TEXT_MESSAGE_CONTENT" event with no "delta" to thread "t1" is refused 400, saying why
    When the agent of tenant "acme" posts an event of type "THINKING_START", which AG-UI 1.0 does not name, to thread "t1"
    Then a device of tenant "acme" reads thread "t1" from its start and gets each event the agent posted, in order
