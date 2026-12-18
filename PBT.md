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
| `TestAssociateShiftModelProp` | `internal/domain/associate` | TestAssociateShiftModelProp: any sequence of certify / break / hours / end-shift / assignability actions leaves the aggregate in the state of a three-flag reference model, rejects exactly the actions the model rejects (with the do |
| `TestRehydrateRoundTripProp` | `internal/domain/associate` | TestRehydrateRoundTripProp: Rehydrate restores exactly the persisted state, raises no event, and keeps the version it was handed. |
| `TestRequirementValidateProp` | `internal/domain/labourplan` | TestRequirementValidateProp: Validate accepts exactly the requirements with a non-blank site, shift and path, non-negative heads and version >= 1; every rejection wraps ErrInvalidRequirement. |
| `TestSupersedesConvergesProp` | `internal/domain/labourplan` | TestSupersedesConvergesProp: ADR 0043's version guard. Whatever the delivery order (and however many redeliveries), folding messages through Supersedes leaves the highest version of each key, so a reordered or duplicated older mes |
| `TestLookupFamilyProp` | `internal/domain/pathcatalog` | TestLookupFamilyProp: an id equal to a prefix, or the prefix + "-" + anything, in any letter case, resolves to a definition whose prefix is the longest one that matches; a bare substring extension ("pickle") never matches; a decla |
| `TestLaborAssignmentModelProp` | `internal/domain/assignment` | TestLaborAssignmentModelProp: against a model of "at most one active path, closed paths in order", Assign (certified) always leaves exactly the new path active, closing the previous one into history with a Reassigned event; an unc |
| `TestResolveSiteKeyProp` | `internal/domain/shared` | TestResolveSiteKeyProp: the plan key is the trimmed canonical siteCode, else the trimmed buildingId; neither is ErrMissingSiteKey; two different non-blank values are ErrConflictingSiteAndBuilding; the result is never blank and the |
| `TestResolveGapLookupProp` | `internal/domain/shared` | TestResolveGapLookupProp: a building id, when present, is always the plan key and the siteCode only scopes the associates; with no building the siteCode is both; neither is ErrMissingSiteKey. The scope is always a trimmed SiteCode |
| `TestNewSiteCodeProp` | `internal/domain/shared` | TestNewSiteCodeProp: NewSiteCode is the trimmed input, idempotent, and unscoped exactly when blank. |
| `TestIdentityConstructorsProp` | `internal/domain/shared` | TestIdentityConstructorsProp: every id/certification constructor accepts exactly the non-empty strings and returns them unchanged (Parse(String(x)) == x). |
| `TestNewInitiatorProp` | `internal/domain/shared` | TestNewInitiatorProp: only mcp and a2a are valid surfaces; a field of up to 128 characters (counted in runes, after trimming) is kept trimmed, a longer one is ErrInvalidInitiator; an initiator with every field blank is still non-z |
| `TestProposedHeadsProp` | `internal/domain/shiftplan` | TestProposedHeadsProp: ProposedHeads is the smallest head count that covers the charge at the planned rate (heads*rate >= charge > (heads-1)*rate), and 0 for a non-positive rate. |
| `TestCommitShiftPlanOneLineProp` | `internal/domain/shiftplan` | TestCommitShiftPlanOneLineProp: a one-line plan is committed iff all four rules hold, with the first violated rule's error otherwise; a committed plan returns exactly the submitted lines and raises one ShiftPlanCommitted. |
| `TestCommitShiftPlanEmptyRejectedProp` | `internal/domain/shiftplan` | TestCommitShiftPlanEmptyRejectedProp: no lines is ErrNoPathPlans whatever the capacity maps hold. |

## Not covered, and why

- `AnalyticsConsumer.Run`/`handleFetchedMessage` (retry, DLQ publish, commit): its reader is a concrete `*kafka.Reader`, so the loop cannot run without a broker. The fuzz targets drive the exported `HandleMessage` (decode + dedupe + apply); the retry/DLQ path stays with the integration tests.
- MCP tool arguments: decoded by the MCP SDK from the typed input structs, there is no repo-owned decoder to fuzz.
- Projector replay and database-backed behaviour: integration tests (testcontainers) cover them.

## Findings

- A2A `decodeStrict` accepted a stray closing bracket (`{}}`): `dec.More()` is false before `}`/`]`. Fixed (the second token must be EOF); the case is a seed of `FuzzDecodeStrictAcceptsOnlyOneJSONValue`.

## Observations (behaviour left unchanged, for the owner)

- `AssociateShift.LogHours` accepts negative hours (they lower `hoursLogged`). Callers feed it `Interval.Hours`, which is negative if the clock goes backwards between assignment start and end. The model test therefore draws non-negative hours only.
- The HTTP handlers decode bodies with `json.NewDecoder(r.Body).Decode(&req)` and no trailing-data check, so a body such as `{}}` or `{} {}` is accepted (the A2A `decodeStrict` rejects it). `FuzzPostBodies` only asserts "never a 5xx", not strictness.
- `ProposePathPlan` without a labour-plan copy wired answers 500 (`ErrProposeNoLabourPlanCopy`, documented as a wiring defect); `FuzzPostBodies` wires the in-memory copy.
- The labour-plan consumer validates the requirement twice (in `decodeLabourPlan` and again in the use case, which the retry classifies as permanent): removing the first check is not observable at the consumer level.
- Idempotency key rule: the kit's generic property was narrowed to the documented ADR 0042 shape (first and last character visible, `^[!-~]([ -~]*[!-~])?$`); the code was not changed.
