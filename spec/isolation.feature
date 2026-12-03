Feature: Isolation between slots
  Every slot runs as the same Nomad workload identity, so every slot can read
  every assignment. A slot on a machine the owner does not control must still
  not get another slot's runner, which would hand it another repository's code
  and secrets.

  @I1
  Scenario: Only the slot an assignment is for can read its runner configuration
    Given a slot has left its public key in its own task directory
    When the fleet assigns it a runner
    Then the runner configuration in the assignment is sealed to that key
    And another slot that reads the assignment cannot open it
