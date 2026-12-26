Feature: Head counts per process path
  As the planner of the shift
  I want how many people each path has at each site, as counts only
  So that another context can project the backlog without knowing who anybody is (ADR 0049)

  Background:
    Given an AssociateShift is started for associate "assoc-1" at site "WH1" with certifications "pack"
    And an AssociateShift is started for associate "assoc-2" at site "WH1" with certifications "pack"
    And associate "assoc-1" is assigned to path "pack"
    And associate "assoc-2" is assigned to path "pack"

  Scenario: A break lowers the working heads
    When the head counts are sampled
    Then the sample of site "WH1" path "PACK" has 2 working and 0 on break at version 1
    When associate "assoc-1" starts a break
    And the head counts are sampled
    Then the sample of site "WH1" path "PACK" has 1 working and 1 on break at version 2

  Scenario: An emptied path is published with zero heads exactly once
    When the head counts are sampled
    And associate "assoc-1" ends their shift
    And associate "assoc-2" ends their shift
    And the head counts are sampled
    Then the sample of site "WH1" path "PACK" has 0 working and 0 on break at version 2
    When the head counts are sampled
    Then the last sampling pass published nothing

  Scenario: An associate with no known site is not counted
    Given an AssociateShift is started for associate "assoc-3" with certifications "pick"
    And associate "assoc-3" is assigned to path "pick"
    When the head counts are sampled
    Then the last sampling pass published 1 samples

  Scenario: A sample carries no associate id
    When the head counts are sampled
    Then no published sample mentions "assoc-"

  Scenario: Legacy: without a sampling pass nothing new is published
    When associate "assoc-1" starts a break
    Then no head count sample was ever published
