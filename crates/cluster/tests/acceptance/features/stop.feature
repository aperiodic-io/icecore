@stop @enterprise
Feature: A node and a gateway stop when their supervisor tells them to
  systemd and Kubernetes stop a process with SIGTERM and wait before they kill it. A node or
  a gateway that is the first process of its container gets no default handling of the
  signal, so it must end on its own: at once, with status 0, and with everything it
  acknowledged on disk as after any other stop.

  @agents
  Scenario: A node and the gateway sent SIGTERM exit with status 0 within seconds
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway with no tenant's token of its own
    When a writer appends 40 batches of 1000 bytes to stream "session-1" with 3 copies
    Then node 1 sent SIGTERM exits with status 0 within 5 seconds
    And the gateway sent SIGTERM exits with status 0 within 5 seconds
    When node 1 is started
    Then node 1 holds exactly the writer's 40 batches
