Feature: Runner supply
  The fleet keeps a runner ready for every queued job it serves, within its
  capacity, and takes back runners nobody needs.

  Background:
    Given a fleet that serves the labels "self-hosted" and "linux"
    And it keeps 2 warm runners and at most 4 runners in all

  @S1
  Scenario: A queued job gets a warm runner
    Given 2 warm runners are ready
    When a job asking for "self-hosted" is queued in saltbo/keel
    Then one warm runner becomes a runner for saltbo/keel

  @S2
  Scenario: Without a warm runner a new one is started for the job
    Given no warm runner is ready
    When a job asking for "self-hosted" is queued in saltbo/keel
    Then a new slot is started, with no runner registered for it yet
    And once it runs it becomes a runner for saltbo/keel

  @S3
  Scenario: The warm pool is refilled after a runner is used
    Given 2 warm runners are ready
    When a job is queued and takes one of them
    Then a new warm runner is started

  @S4
  Scenario: The fleet stays within its maximum
    Given 4 runners exist
    When more jobs are queued than there are runners
    Then no further runner is started until one finishes

  @S5
  Scenario: A job asking for labels the fleet lacks is left alone
    When a job asking for "self-hosted" and "gpu" is queued
    Then no runner is started for it

  @S6
  Scenario: A runner nobody needs is taken back
    Given a runner was made for a job in saltbo/keel
    When another runner takes that job
    And the grace period passes
    Then the unused runner is stopped and unregistered

  @S7
  Scenario: A runner that does not take its job is replaced
    Given a running runner for saltbo/keel has not taken a job for longer than the stuck limit
    And saltbo/keel still has a queued job
    Then that runner is stopped and a new one is made for the job

  @S8
  Scenario: A late event does not bring back a finished job
    Given a job has finished
    When a delayed "queued" event for it arrives
    Then no runner is made for it

  @S9
  Scenario: A missed event is caught up by the next poll
    Given a job was queued while no event reached the fleet
    When the fleet polls the repository
    Then a runner is made for the job

  @S10
  Scenario: A repository with recent jobs keeps a runner waiting for it
    Given the fleet keeps a repository hot for 15 minutes after its last job
    And a job in saltbo/keel has just finished
    When a warm runner is ready
    Then it becomes a runner for saltbo/keel before any job is queued
    And the next job queued in saltbo/keel is taken by it

  @S11
  Scenario: A repository that went quiet gives its waiting runner back
    Given saltbo/keel has a runner waiting for it
    When 15 minutes pass without a job in saltbo/keel
    Then the waiting runner is stopped and unregistered

  @S12
  Scenario: A slot that ends outside the fleet gives up its registration
    Given a runner was made for a job in saltbo/keel
    When its slot stops without the fleet, before taking the job
    Then the runner is unregistered
    And a new runner is made for the job

  @S13
  Scenario: A waiting runner gives way to a queued job when the fleet is full
    Given 4 runners exist and one of them waits for saltbo/wordkith, which has no queued job
    When jobs are queued in saltbo/keel that the other runners cannot take
    Then the runner waiting for saltbo/wordkith is stopped and unregistered
    And its place goes to a runner for saltbo/keel

  @S14
  Scenario: A runner running a job is never stopped
    Given a runner for saltbo/keel is running a job
    And the fleet has restarted and has not yet seen that job
    When the runner looks unneeded or stuck
    Then GitHub is asked whether the runner is busy
    And the runner keeps running
