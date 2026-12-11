@core @enterprise
Feature: A cluster is Core: two nodes keep two copies, with no tenant in it
  `icecore-node` runs a cluster in the open-source Core: `init --nodes N` writes configs that ask
  for the lesser of three copies and the nodes, and a two-node cluster acknowledges a batch only
  once both hold it, so either serves every acknowledged batch alone. The same rule is the
  default of a config that does not say (`target_copies`).

  Scenario: init asks for no more copies than there are nodes
    Given a 1-node cluster with 1 MiB segments
    Then the operator initialising 2 nodes writes configs that ask for 2 copies
    And the operator initialising 3 nodes writes configs that ask for 3 copies

  Scenario: A two-node cluster acknowledges at two copies, and either node alone serves every acknowledged batch
    Given a 2-node cluster with 1 MiB segments
    When a writer appends 40 batches of 1000 bytes with 2 copies
    Then every acknowledged batch is readable from node 0
    And every acknowledged batch is readable from node 1
    When node 0 is killed
    Then every acknowledged batch is readable from node 1
