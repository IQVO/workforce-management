# Property-based and fuzz tests

> Fleet rule: `.claude/rules/fleet/property-and-fuzz-testing.md`. Run: `make prop` (rapid, 1000 checks), `make fuzz-smoke` (every `Fuzz*`, 10s each).

## Fuzz targets (Go native fuzzing)

| Target | Package | Contract |
|---|---|---|
| `FuzzDecodeStrictAcceptsOnlyOneJSONValue` | `internal/adapters/inbound/a2a` | FuzzDecodeStrictAcceptsOnlyOneJSONValue: any bytes either decode or are rejected; an accepted document is one JSON value (trailing data, including a stray closing bracket, is never accepted), or empty (documented: an absent docume |
| `FuzzParseSkillRequest` | `internal/adapters/inbound/a2a` | FuzzParseSkillRequest: any text part either parses to a request that names a skill or is answered as a 400 malformed-request problem; never a panic, never another status. |
| `FuzzRunSkillArguments` | `internal/adapters/inbound/a2a` | FuzzRunSkillArguments: any argument bytes for any skill, run over the real use cases on in-memory repositories with a seeded plan and associate, never panic and are answered as data or as a classified problem (400/404/409): a 500  |
| `FuzzPostBodies` | `internal/adapters/inbound/http` | FuzzPostBodies: any request body on any POST route, with a valid Idempotency-Key, over the real use cases on in-memory repositories (which never fail), never panics and is never a 5xx: the body is either accepted or refused with a |
| `FuzzDecodeCursor` | `internal/adapters/inbound/http/page` | FuzzDecodeCursor: any string is either rejected with ErrInvalidCursor or decodes to a position with a non-empty id that re-encodes to a cursor decoding to the same position. |
| `FuzzLimitAndCursorQuery` | `internal/adapters/inbound/http/page` | FuzzLimitAndCursorQuery: any raw query string never panics the query readers, and Limit only ever returns a value inside 1..MaxLimit. |
| `FuzzAnalyticsConsumerEventData` | `internal/adapters/inbound/kafka` | FuzzAnalyticsConsumerEventData: a well-formed CloudEvent envelope around ANY data payload and id never panics the projector and never yields anything but nil or a decode error. |
| `FuzzAnalyticsConsumerRawMessage` | `internal/adapters/inbound/kafka` | FuzzAnalyticsConsumerRawMessage: any bytes at all never panic the projector and never yield anything but nil or a decode error. |
| `FuzzLabourPlanConsumerEventData` | `internal/adapters/inbound/kafka` | FuzzLabourPlanConsumerEventData: a well-formed CloudEvent envelope around ANY data payload and id never panics the consumer and never makes it return an error; the offset is committed once, at most one row is stored (and it satisf |
| `FuzzLabourPlanConsumerRawMessage` | `internal/adapters/inbound/kafka` | FuzzLabourPlanConsumerRawMessage: any bytes at all on the topic never panic the consumer and never make it return an error (a non-CloudEvent is dead-lettered, then committed). |
| `FuzzQualificationConsumerEventData` | `internal/adapters/inbound/kafka` | FuzzQualificationConsumerEventData: a well-formed CloudEvent envelope around ANY data payload and id never panics the qualification consumer and never makes it return an error; the offset is committed once, at most one row is stored (and it satisfies the contract) and a dead letter carries the raw bytes. |
| `FuzzQualificationConsumerRawMessage` | `internal/adapters/inbound/kafka` | FuzzQualificationConsumerRawMessage: any bytes at all on the topic never panic the qualification consumer and never make it return an error (a non-CloudEvent is dead-lettered, then committed). |
| `FuzzLookupNeverPanics` | `internal/domain/pathcatalog` | FuzzLookupNeverPanics: any id either resolves to a declared definition or is ErrUnknownPath. |
| `FuzzResolveSiteKey` | `internal/domain/shared` | FuzzResolveSiteKey: any pair of strings resolves to a trimmed non-blank key or one of the two documented errors, never a panic. |
| `FuzzParsePathSiteKey` | `internal/domain/shared` | FuzzParsePathSiteKey: a path site key is used exactly as given; only the empty string is refused. |

## Properties (pgregory.net/rapid)

| Test | Package | Property |
|---|---|---|
| `TestIdempotencyKeyShapeProp` | `internal/adapters/inbound/http` | TestIdempotencyKeyShapeProp: 1..128 printable ASCII characters whose first and last are visible (ADR 0042, schema `^[!-~]([ -~]*[!-~])?$`) are valid; an empty key, one longer than 128, one that starts or ends with a space, or any  |
| `TestCursorRoundTripProp` | `internal/adapters/inbound/http/page` | TestCursorRoundTripProp: Decode(Encode(p)) == p for every position with a non-empty id. |
| `TestPagesConcatenateToTheFullListProp` | `internal/adapters/inbound/http/page` | TestPagesConcatenateToTheFullListProp: walking a keyset-ordered collection page by page returns every row once, in order, never more than `limit` per page, and ends on a page without a cursor. |
| `TestLimitProp` | `internal/adapters/inbound/http/page` | TestLimitProp: Limit accepts exactly the integers 1..MaxLimit and rejects everything else. |
| `TestAnalyticsConsumerExactlyOnceProp` | `internal/adapters/inbound/kafka` | TestAnalyticsConsumerExactlyOnceProp: delivering a stream of valid projecting events, with arbitrary redeliveries mixed in, applies each distinct CloudEvents id exactly once, in the first delivery's order, and never applies a type |
| `TestAssociateShiftModelProp` (+ `...PropCoverage`) | `internal/domain/associate` | Wave 2 model test (see "Model-based coverage"): every command incl. illegal ones, full event postconditions, RehydrateAtSite round trip, generator coverage. |
| `TestRehydrateRoundTripProp` | `internal/domain/associate` | TestRehydrateRoundTripProp: Rehydrate restores exactly the persisted state, raises no event, and keeps the version it was handed. |
| `TestRequirementValidateProp` | `internal/domain/labourplan` | TestRequirementValidateProp: Validate accepts exactly the requirements with a non-blank site, shift and path, non-negative heads and version >= 1; every rejection wraps ErrInvalidRequirement. |
| `TestSupersedesConvergesProp` | `internal/domain/labourplan` | TestSupersedesConvergesProp: ADR 0043's version guard. Whatever the delivery order (and however many redeliveries), folding messages through Supersedes leaves the highest version of each key, so a reordered or duplicated older mes |
| `TestSupersedesFoldConvergesProp` | `internal/domain/qualification` | TestSupersedesFoldConvergesProp: whatever the delivery order, folding messages through Supersedes leaves, per name, the record of the highest version, so a reordered or repeated older message (a grant behind a tombstone included) never rolls the copy back. |
| `TestHoldsMatchesTheWindowProp` | `internal/domain/qualification` | TestHoldsMatchesTheWindowProp: Holds is true exactly for a non-revoked record whose window contains the day, both ends inclusive, and Evaluate agrees with it on the exact name. |
| `TestLookupFamilyProp` | `internal/domain/pathcatalog` | TestLookupFamilyProp: an id equal to a prefix, or the prefix + "-" + anything, in any letter case, resolves to a definition whose prefix is the longest one that matches; a bare substring extension ("pickle") never matches; a decla |
| `TestLaborAssignmentModelProp` (+ `...PropCoverage`) | `internal/domain/assignment` | Wave 2 model test (see "Model-based coverage"): Assign/AssignBy/EndActive incl. the uncertified refusal, full event postconditions with the initiator, Rehydrate round trip, generator coverage. |
| `TestCommitShiftPlanLinesProp` | `internal/domain/shiftplan` | A 1-4 line plan commits iff every line passes every rule, else the first broken rule of the first broken line (reference oracle); committed lines are a copy, `PlannedHeadsFor` matches a linear-scan oracle, one `ShiftPlanCommitted`, Rehydrate round trip. |
| `TestRosterServiceModelProp` (+ `...PropCoverage`) | `internal/application/usecases` | Application-layer model test of the roster use cases over the in-memory adapters (see "Model-based coverage"). |
| `TestResolveSiteKeyProp` | `internal/domain/shared` | TestResolveSiteKeyProp: the plan key is the trimmed canonical siteCode, else the trimmed buildingId; neither is ErrMissingSiteKey; two different non-blank values are ErrConflictingSiteAndBuilding; the result is never blank and the |
| `TestResolveGapLookupProp` | `internal/domain/shared` | TestResolveGapLookupProp: a building id, when present, is always the plan key and the siteCode only scopes the associates; with no building the siteCode is both; neither is ErrMissingSiteKey. The scope is always a trimmed SiteCode |
| `TestNewSiteCodeProp` | `internal/domain/shared` | TestNewSiteCodeProp: NewSiteCode is the trimmed input, idempotent, and unscoped exactly when blank. |
| `TestIdentityConstructorsProp` | `internal/domain/shared` | TestIdentityConstructorsProp: every id/certification constructor accepts exactly the non-empty strings and returns them unchanged (Parse(String(x)) == x). |
| `TestNewInitiatorProp` | `internal/domain/shared` | TestNewInitiatorProp: only mcp and a2a are valid surfaces; a field of up to 128 characters (counted in runes, after trimming) is kept trimmed, a longer one is ErrInvalidInitiator; an initiator with every field blank is still non-z |
| `TestProposedHeadsProp` | `internal/domain/shiftplan` | TestProposedHeadsProp: ProposedHeads is the smallest head count that covers the charge at the planned rate (heads*rate >= charge > (heads-1)*rate), and 0 for a non-positive rate. |
| `TestCommitShiftPlanOneLineProp` | `internal/domain/shiftplan` | TestCommitShiftPlanOneLineProp: a one-line plan is committed iff all four rules hold, with the first violated rule's error otherwise; a committed plan returns exactly the submitted lines and raises one ShiftPlanCommitted. |
| `TestCommitShiftPlanEmptyRejectedProp` | `internal/domain/shiftplan` | TestCommitShiftPlanEmptyRejectedProp: no lines is ErrNoPathPlans whatever the capacity maps hold. |

## Model-based coverage

Wave 2 (fleet standard section 1): every package under `internal/domain` and the main use-case service, sorted
into the classes A-E, with the test each class requires.

| Package | Class | Why | Test |
|---|---|---|---|
| `internal/domain/assignment` | A | `LaborAssignment`: commands `Assign`, `AssignBy`, `EndActive`; `Rehydrate` | `TestLaborAssignmentModelProp` + `...PropCoverage` (new, replaces the wave-1 model) |
| `internal/domain/associate` | A | `AssociateShift`: `Certify`, `StartBreak`, `EndBreak`, `LogHours`, `EndShift`, `SetVersion`, query `CanBeAssigned`; `Rehydrate`/`RehydrateAtSite` | `TestAssociateShiftModelProp` + `...PropCoverage` (upgraded), `TestRehydrateRoundTripProp` |
| `internal/domain/shiftplan` | B | `ShiftPlan` has a factory (`CommitShiftPlan`) and getters but no command method, so there is no lifecycle to model; `ProposedHeads` is pure math | `TestCommitShiftPlanLinesProp` (new: reference oracle over multi-line plans), `TestCommitShiftPlanOneLineProp`, `TestCommitShiftPlanEmptyRejectedProp`, `TestProposedHeadsProp` |
| `internal/domain/labourplan` | B + C | `Validate` is a pure rule set; `Supersedes` is the version guard of the local labour-plan copy (replay) | `TestRequirementValidateProp`, `TestSupersedesConvergesProp` (any delivery order or redelivery converges to the highest version); wave 1, unchanged |
| `internal/domain/qualification` | B + C | `Holds`/`Evaluate` are pure window and exact-name rules; `Supersedes` is the version guard (with the revoke-first tombstone) of the local qualification copy (replay) | `TestSupersedesFoldConvergesProp` (any delivery order or redelivery converges to the highest version per name), `TestHoldsMatchesTheWindowProp` |
| `internal/domain/pathcatalog` | B + D | `Lookup` is a pure longest-prefix match over untrusted path ids | `TestLookupFamilyProp`, `FuzzLookupNeverPanics`; wave 1, unchanged |
| `internal/domain/shared` | B + D | ids, `SiteCode`, `Initiator`, site-key parsers, event constructors | `TestResolveSiteKeyProp`, `TestResolveGapLookupProp`, `TestNewSiteCodeProp`, `TestIdentityConstructorsProp`, `TestNewInitiatorProp`, `FuzzResolveSiteKey`, `FuzzParsePathSiteKey`; wave 1, unchanged |
| `internal/application/usecases` | A (service) | the roster use cases over the two aggregates | `TestRosterServiceModelProp` + `...PropCoverage` (new) |

Each harness is a struct with one method per action, run with `t.Repeat`. The `""` action is the invariant. A
`...PropCoverage` twin counts actions and states through `model_coverage_test.go` and fails unless every action
ran and every listed state was reached.

- **LaborAssignment.** The model is the open interval and the list of closed ones, built from the drawn path,
  start and end. Actions are `assign` (3 in 4 certified; the same path again is allowed; `Assign` or `AssignBy`
  with a zero or an MCP initiator), `endActive` (also with nothing open), and `observe`. Illegal command: an
  uncertified assign must fail with `ErrCertificationRequired` and leave the state and the pending events
  unchanged. Postconditions: the exact `LaborAssigned` / `LaborReassigned` events (time, from and to path,
  initiator), the interval `EndActive` returns, and every getter compared as one view. The invariant also checks
  that closed intervals report their own duration, that `History()` returns a copy, and that
  `Rehydrate(getters)` equals the aggregate. One run in three starts from a rehydrated aggregate with history,
  an open interval and a version other than 1. Coverage requires the states active, closed and reassigned.
- **AssociateShift.** The model is two flags, the hours, a set of certifications, the site and the version. The
  shift starts through `NewAssociateShift` or `NewAssociateShiftAtSite`, with duplicate or empty
  certifications. Illegal commands: anything after the end (`ErrShiftEnded`), a second break
  (`ErrAlreadyOnBreak`), ending a break that was never started (`ErrNotOnBreak`), and hours past the cap
  (`ErrMaxHoursExceeded`). The test draws the boundary amounts itself: 0, exactly the hours left, and a quarter
  hour more than that. Postconditions are the exact events; ending the shift twice raises one
  `AssociateShiftEnded`. The invariant checks that `RehydrateAtSite(getters)` equals the aggregate and raises
  nothing. Coverage requires the states onBreak, atCap, ended and endedOnBreak.
- **Roster service** (`TestRosterServiceModelProp`). The test wires `StartAssociateShift` (including restart),
  `CertifyAssociate`, `StartBreak`, `EndBreak`, `AssignLabor` (with the real path catalogue) and
  `EndAssociateShift` over `memory.AssociateRepo` / `memory.AssignmentRepo`. The clock moves in steps of 0,
  30 min, 1 h, 3 h or 5 h, and the cap is 8 h. The model keeps one record per associate covering both
  aggregates. One draw in eight names an associate who was never rostered.
  - Every command must return the model's error.
  - A refused command publishes nothing and changes no stored row.
  - An accepted command publishes exactly the model's domain events. The test encodes them through the real
    `kafka.AnalyticsPublisher`, decodes them with `cloudevents.Decode`, and checks the CloudEvents type, subject,
    Kafka key (the associate) and count.
  - After every step the invariant compares the stored roster rows (flags, hours, certifications, site,
    version), the assignments, `CountActiveByPath` and `CountActiveByPathAtSite` with the model.
  - The labour metrics port records one acceptance, or one rejection with the mapped reason, per `AssignLabor`.
  - The coverage twin requires 19 outcomes, including reassign past the cap, end past the cap, restart while
    assigned, and ending twice. It pools three `rapid.Check` runs and missed none in 300 repetitions.
- **Not modelled: Idempotency-Key replay.** The guard (`RequireIdempotencyKey`) is HTTP middleware bound to a
  `*pgxpool.Pool`, and there is no in-memory store, so it cannot run over the in-memory adapters. Its replay and
  conflict behaviour stays with the integration tests (testcontainers Postgres).
- Every coverage test passes `go test -run Coverage -count=200` (the service one `-count=300`) at rapid's default
  100 checks, which is how gremlins runs them. Every test name contains `Prop`, so `make prop` runs them at 1000
  checks.
- **Hand mutations.** The tests killed all 14 hand mutants (`go test -overlay`, nothing written to the tree):
  - from and to swapped in `LaborReassigned`
  - initiator dropped from `LaborAssigned`
  - `EndActive` returning `End == nil`
  - `Certify` no longer guarded on an ended shift
  - the new hours left out of the cap check
  - wrong `AssociateBreakEnded` time
  - `RehydrateAtSite` dropping the site
  - `CommitShiftPlan` aliasing the caller's lines
  - `CommitShiftPlan` checking only the first line
  - certification taken from the catalogue id instead of its prefix
  - `AssignLabor` not saving the logged hours
  - `EndAssociateShift` not saving the closed assignment
  - `EndAssociateShift` ignoring the cap
  - `EndBreak` ignoring its refusal

## Not covered, and why

- `AnalyticsConsumer.Run`/`handleFetchedMessage` (retry, DLQ publish, commit): its reader is a concrete `*kafka.Reader`, so the loop cannot run without a broker. The fuzz targets drive the exported `HandleMessage` (decode + dedupe + apply); the retry/DLQ path stays with the integration tests.
- MCP tool arguments: decoded by the MCP SDK from the typed input structs, there is no repo-owned decoder to fuzz.
- Projector replay and database-backed behaviour: integration tests (testcontainers) cover them.

## Findings

- `LaborAssignment.EndActive` copied the active interval before it closed it. The "closed interval" it returned
  therefore had `End == nil` and differed from the entry it had just appended to `History` (first
  counterexample of the wave-2 model: assign at t0, `EndActive` at t0). Fixed in its own commit: it now returns
  a copy of the recorded history entry. The only caller, `EndAssociateShift`, uses `closed.Hours(now)`, which
  gives the same value either way, so no visible behaviour changes. Regression:
  `TestEndActive_ReturnsTheClosedIntervalWithItsEnd`.
- A2A `decodeStrict` accepted a stray closing bracket (`{}}`): `dec.More()` is false before `}`/`]`. Fixed (the second token must be EOF); the case is a seed of `FuzzDecodeStrictAcceptsOnlyOneJSONValue`.

## Observations (behaviour left unchanged, for the owner)

- `EndAssociateShift` refuses to end a shift with `ErrMaxHoursExceeded` when closing the open assignment would
  take the logged hours past `MaxHoursPerShift`. Nothing is saved, and the open assignment keeps accruing
  hours, so that associate can never be ended. `AssignLabor` refuses a reassignment in the same way. The only
  way out is a restart (`StartAssociateShift`), which resets the hours and keeps the open assignment. The model
  pins this behaviour (`err:maxHoursOnEnd`, `err:maxHoursOnReassign`), and so does
  `TestEndAssociateShift_LogHoursExceedsMax`. Whether an over-cap shift should still end (clamped, or flagged)
  is for the owner to decide.
- A restart (`StartAssociateShift` for an associate who is already rostered) replaces the roster entry: hours
  0, the new certifications, off break. It keeps the labour assignment as it was, so the next reassign or end
  logs the whole interval from before the restart into the new shift. The model pins this
  (`ok:restartWhileAssigned`).
- A break does not pause an open assignment. The interval keeps running during the break, and its full length
  is logged on the next reassign or end.
- Certifying an associate with a certification they already hold is accepted and raises another
  `AssociateCertified`.
- **Fixed in the PR `fix/workforce-loghours-nonnegative`: `AssociateShift.LogHours` accepted negative hours** (they lowered `hoursLogged`, handing the associate back room under the max-hours cap). Callers feed it `Interval.Hours`, which is negative when the clock goes backwards between assignment start and end. `LogHours` now refuses a negative or NaN amount with `associate.ErrInvalidHours` (after the ended-shift check, before the cap; nothing changes), answered as `409 invalid-hours` on REST (RETRYABLE: the interval is non-negative again once the clock has caught up), as a business-rule 409 on A2A, and counted as `invalid_hours` in `workforce.labor_assignments`. `AssignLabor` and `EndAssociateShift` therefore refuse to close an interval measured against a backwards clock until the clock passes the assignment's start. The shift model now draws negative amounts and expects `ErrInvalidHours`.
- The HTTP handlers decode bodies with `json.NewDecoder(r.Body).Decode(&req)` and no trailing-data check, so a body such as `{}}` or `{} {}` is accepted (the A2A `decodeStrict` rejects it). `FuzzPostBodies` only asserts "never a 5xx", not strictness.
- `ProposePathPlan` without a labour-plan copy wired answers 500 (`ErrProposeNoLabourPlanCopy`, documented as a wiring defect); `FuzzPostBodies` wires the in-memory copy.
- The labour-plan consumer validates the requirement twice (in `decodeLabourPlan` and again in the use case, which the retry classifies as permanent): removing the first check is not observable at the consumer level.
- Idempotency key rule: the kit's generic property was narrowed to the documented ADR 0042 shape (first and last character visible, `^[!-~]([ -~]*[!-~])?$`); the code was not changed.

- cloudevents.Decode tolerates member order and numbers beyond float64 inside `data` (harness-template decision 0003): the SDK failed the envelope, dropped the members after `data` or cut `data` short, so a valid event was rejected as not-a-CloudEvent. `cloudevents_order_test.go` pins it.
