Feature: Workflow job events
  GitHub tells the fleet about jobs through the App's webhook. Events make the
  fleet fast; polling keeps it correct when events are lost.

  @W1
  Scenario: An event that is not signed with the webhook secret is refused
    When an event arrives with a wrong signature
    Then it is refused and changes nothing

  @W2
  Scenario: A queued job event becomes demand at once
    When a signed event says a job asking for "self-hosted" is queued in saltbo/keel
    Then the fleet counts one queued job for saltbo/keel
