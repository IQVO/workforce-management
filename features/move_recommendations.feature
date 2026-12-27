Feature: Labour move recommendations
  As the supervisor of a shift
  I want to be told how many people to move to a path that will miss a cutoff
  So that I can decide the move and make the assignments myself (ADR 0049)

  Background:
    Given an AssociateShift is started for associate "assoc-1" at site "WH1" with certifications "pick,pack"
    And an AssociateShift is started for associate "assoc-2" at site "WH1" with certifications "pick,pack"
    And an AssociateShift is started for associate "assoc-3" at site "WH1" with certifications "pick,pack"
    And a ShiftPlan is committed for building "WH1" shift "shift-1" with lines:
      | pathId | plannedHeads | plannedRate | plannedHours | installedStations |
      | pick   | 3            | 30          | 24           | 10                |
      | pack   | 1            | 30          | 8            | 10                |
    And associate "assoc-1" is assigned to path "pick"
    And associate "assoc-2" is assigned to path "pick"
    And associate "assoc-3" is assigned to path "pick"

  @bdd
  Scenario: Two heads from an idle path
    When path "PICK" is projected OK with 3 working, 0 required and 0 backlog units
    And path "PACK" is projected AT_RISK with 0 working, 2 required and 80 backlog units
    Then there are 1 move recommendations
    And recommendation "rec-1" moves 2 heads from "PICK" to "PACK" and is PROPOSED

  @bdd
  Scenario: Unqualified people lower the number
    Given an AssociateShift is started for associate "assoc-4" at site "WH1" with certifications "slam"
    And a ShiftPlan is committed for building "WH1" shift "shift-1" with lines:
      | pathId | plannedHeads | plannedRate | plannedHours | installedStations |
      | pick   | 3            | 30          | 24           | 10                |
      | slam   | 1            | 30          | 8            | 10                |
    When path "PICK" is projected OK with 3 working, 0 required and 0 backlog units
    And path "SLAM" is projected AT_RISK with 0 working, 2 required and 80 backlog units
    Then there are 0 move recommendations

  @bdd
  Scenario: The donor is never taken below its requirement
    When path "PICK" is projected OK with 3 working, 2 required and 40 backlog units
    And path "PACK" is projected AT_RISK with 0 working, 3 required and 80 backlog units
    Then recommendation "rec-1" moves 1 heads from "PICK" to "PACK" and is PROPOSED

  @bdd
  Scenario: The donor keeps one head while it has work
    When path "PICK" is projected OK with 3 working, 0 required and 5 backlog units
    And path "PACK" is projected AT_RISK with 0 working, 3 required and 80 backlog units
    Then recommendation "rec-1" moves 2 heads from "PICK" to "PACK" and is PROPOSED

  @bdd
  Scenario: Accepting records the decision and moves nobody
    Given path "PICK" is projected OK with 3 working, 0 required and 0 backlog units
    And path "PACK" is projected AT_RISK with 0 working, 2 required and 80 backlog units
    When the supervisor accepts recommendation "rec-1"
    Then the last request succeeds with status 200
    And recommendation "rec-1" moves 2 heads from "PICK" to "PACK" and is ACCEPTED
    And the active heads on path "pick" are 3
    And the active heads on path "pack" are 0
    When the supervisor dismisses recommendation "rec-1"
    Then the request is rejected with status 409 and problem type "move-recommendation-not-open"

  @bdd
  Scenario: A dismissed move is not proposed again while it lasts
    Given path "PICK" is projected OK with 3 working, 0 required and 0 backlog units
    And path "PACK" is projected AT_RISK with 0 working, 2 required and 80 backlog units
    When the supervisor dismisses recommendation "rec-1"
    And path "PACK" is projected AT_RISK with 0 working, 2 required and 90 backlog units
    Then there are 1 move recommendations

  @bdd
  Scenario: A newer projection that changes the need expires the recommendation
    Given path "PICK" is projected OK with 3 working, 0 required and 0 backlog units
    And path "PACK" is projected AT_RISK with 0 working, 2 required and 80 backlog units
    When path "PACK" is projected OK with 0 working, 0 required and 0 backlog units
    Then recommendation "rec-1" moves 2 heads from "PICK" to "PACK" and is EXPIRED
    And there are 1 move recommendations

  @bdd
  Scenario: An expired recommendation cannot be accepted
    Given path "PICK" is projected OK with 3 working, 0 required and 0 backlog units
    And path "PACK" is projected AT_RISK with 0 working, 2 required and 80 backlog units
    When 10 minutes pass
    And the supervisor accepts recommendation "rec-1"
    Then the request is rejected with status 409 and problem type "move-recommendation-not-open"
    And recommendation "rec-1" moves 2 heads from "PICK" to "PACK" and is EXPIRED

  @bdd
  Scenario: An unknown recommendation is not found
    When the supervisor accepts recommendation "nope"
    Then the request is rejected with status 404 and problem type "move-recommendation-not-found"

  @bdd
  Scenario: Disabled, projections are ignored and assignments behave as before
    Given move recommendations are disabled
    And an AssociateShift is started for associate "assoc-9" at site "WH1" with certifications "pack"
    When path "PACK" is projected AT_RISK with 0 working, 2 required and 80 backlog units
    Then there are 0 move recommendations
    When associate "assoc-9" is assigned to path "pack"
    Then the last request succeeds with status 201
    When the supervisor accepts recommendation "rec-1"
    Then the request is rejected with status 404 and problem type "move-recommendation-not-found"
