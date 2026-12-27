---
id: 0047-associate-qualifications-as-a-local-copy
slug: /adr/0047-associate-qualifications-as-a-local-copy
title: 0047. Associate qualifications as a local copy of workforce-scheduling's registry
sidebar_label: 47. Associate qualifications as a local copy
sidebar_position: 48
description: "ADR 0047: workforce-scheduling owns the qualification registry; this context keeps a version-guarded local copy of its QualificationGranted and QualificationRevoked events and the AssignLabor gate accepts the union of that copy and the legacy certification list. Names are compared byte for byte; a case-only difference grants nothing and is counted. The legacy certification surface is deprecated, with the strangler window and the exit criteria of the later 410."
---

# 47. Associate qualifications as a local copy of workforce-scheduling's registry

## Status

Accepted (2026-12-23). First step of the strangler: consume, store, union in the gate, deprecate. Nothing is removed and no
existing behaviour changes: an associate qualified today is qualified tomorrow. It extends
[ADR 0003](./0003-certification-gated-single-active-assignment.md) and [ADR 0009](./0009-hazmat-certification-via-existing-path-gating.md)
(a path's required certification is the certification of the same name); those records are not edited.

## Context

The `workforce-scheduling` context owns who may work when, days ahead. A schedule needs a qualification as a
fact with dates, not a flag read at the start of a shift, so the registry of an associate's qualifications moved
there (its ADR 0010). It publishes `QualificationGranted` and `QualificationRevoked` on
`warehouse.workforce-scheduling.events` (its ADR 0011), key and subject the associate id, and states what a
consumer must do: dedupe on the CloudEvents `id`, keep the highest `version` per associate and qualification,
tombstone a revoke that arrives first, and never fold case.

This context owns the gate: `AssignLabor` refuses an assignment to a path whose certification the associate lacks.
Until now the only source was `CertifyAssociate` (`POST /associates/{id}/certifications`, and the
`certifications` field of `StartAssociateShift`), a flag that never expires. Fleet rules forbid a call to a sibling
for this, so the gate reads a local copy.

## Decision

1. **A local copy, `associate_qualifications` (migration 000007).** One row per `(associate_id, name)`, both
   `TEXT COLLATE "C"` so Go, the in-memory twin and a Debian Postgres order and compare keys by bytes (a test on
   `information_schema.columns` pins it). Columns: `valid_from` and `valid_until` (`date`, `valid_until` NULL means
   it does not expire), `version`, `revoked`. A CHECK keeps a grant with its first day and a window that does not
   end before it, and a tombstone with no window, and a CHECK keeps both keys at 1 to 64 BYTES
   (`octet_length`), the producer's own bound. The id claim is `qualification_consumed_events`, in the same
   transaction as the save, like `labour_plan_consumed_events`. The shape is checked before the table is: a name
   and an associate id are 1-64 bytes of valid UTF-8 with no control character and no U+FFFD (the only trace a
   JSON decoder leaves of a lone surrogate or a malformed byte, so a stored name is always what was published), and
   a version stays inside 1..2147483647. Nothing is trimmed, folded or normalised.
2. **Apply rules** (`RecordQualification`, `qualification.Record.Supersedes`). Dedupe on the CloudEvents `id`.
   Per associate AND name the highest `version` wins; an equal or lower version is a no-op, and the store repeats
   the guard in the upsert (`WHERE version < EXCLUDED.version`). The `version` belongs to the producer's whole
   profile, so a lower-versioned grant of another name is still news and the versions received are not
   consecutive. A `QualificationRevoked` for a name never seen is stored as a tombstone at its version: a later
   grant of a lower or equal version is refused, a higher one grants again. The outcomes are `applied`,
   `duplicate`, `stale`, `tombstoned`. `Save` reports whether the row changed: a write the store's guard turned into
   a no-op (another writer committed a greater version between the read and the write) is `stale`, never `applied`,
   so the counters and the last-applied gauge do not over-count.
3. **The consumer** (`inbound/kafka.QualificationConsumer`) mirrors the labour-plan consumer: topic wait
   ([ADR 0045](./0045-group-consumers-wait-for-their-topics-before-joining.md)), earliest offset on a new group,
   commit after handling, only `cmd/workforce` runs it, on the group it exposes as `Group()`. It acts on the full
   types `com.warehouse.wms.workforce-scheduling.associate.QualificationGranted` and `...QualificationRevoked`
   (the producer's subdomain segment is `wms`) and commits past every other type of the topic. **Poison**, parked
   at once in `<topic>.dlq` with error headers, counted as `poison` and committed past: a message that is not a
   valid CloudEvent; whose `dataschema` is not `urn:warehouse:workforce-scheduling:events:<EventName>:v1` of its own
   type (a breaking change of the producer is a new `.v2` type, never a mutation); whose `subject` is not the
   associate id (the producer's ordering key); a name or an id outside the shape above; a version outside
   1..2147483647; a grant without a valid `valid_from` or with an inverted window; or a write the store refuses
   because of the data itself (SQLSTATE class 22, data exception, or 23, constraint violation). It never stops the
   loop and never blocks the partition. A failure to write the dead letter stops `Run`, as everywhere in this repo.
   **A database blip is not poison.** Any other failure of the apply (connection, timeout, serialization, failover,
   anything unclassified) is retried for as long as the consumer lives, with a jittered backoff that grows from
   500 ms to a 30 s cap: nothing is dead-lettered and the offset stays uncommitted until the message is applied,
   so a lost revocation can never keep an associate qualified. Each failed attempt is a `retried` count and a
   WARN, so a partition stuck on an unreachable database is a visible number; the consumer stopping ends the
   retries and the message is redelivered on the next start (the claim rolls back with the failed attempt).
   **Replaying a dead letter** is safe and idempotent: read the message from `<topic>.dlq`, fix what it was parked
   for at the producer, and publish the value back to `warehouse.workforce-scheduling.events` with its key, or let
   the producer re-publish the fact under a new CloudEvents id; the claim on the id and the version guard make a
   second delivery of the same fact a no-op and a late one of an older fact `stale`. Nothing here replays by
   itself.
4. **It is off by default.** `QUALIFICATION_CONSUMER_GROUP` is OPTIONAL, the one difference from
   `LABOUR_PLAN_CONSUMER_GROUP`, which is required: nothing is deployed on the producer's side, its topic does not
   exist, and an image that fails to boot over a topic that is not there would turn a release into an outage.
   Unset means no consumer and an empty copy, so the legacy list decides alone, as before. The chart renders the
   variable empty (`qualification.consumerGroup`).
5. **The gate is the union.** An associate qualifies for a path when the legacy certification list holds the
   required string OR the copy holds a non-revoked qualification named exactly that string whose window contains
   the day of the clock, both ends inclusive, `valid_until` absent meaning open. The required string is today's:
   the path family's canonical lower-case `matchPrefix` from the catalogue, so a copy holding `pick` satisfies
   `PICK`, `pick` and `pick-zone-a`. **Case-exact**: `Pick` does not qualify for the pick path and is never folded.
   When nothing in the copy qualifies the associate but a non-revoked name equals the required one ignoring case,
   the gate logs a WARN and counts `qualification_case_mismatch_total` (once per evaluation, without an associate
   or a name in the label), so the silent case is visible; it changes no decision. **The day is an interim limit.**
   The producer states the days of a window, and the date of a shift, as the SITE's local dates (its AsyncAPI
   "Conventions"); its ADR 0010 decision 8, "today is the UTC day of the clock", is only its own check, at grant
   time, of whether a window has already ended, and says the holder takes the day its caller asks about. This gate
   has neither the shift's date nor the site's zone, so it asks about the UTC day of its clock. The error is
   bounded by the site's offset from UTC, in hours, on the day a window starts or ends, and goes both ways: in a
   zone ahead of UTC the first hours of the first local day are refused, and a window that ended yesterday locally
   still holds in the first hours of today (a grant); in a zone behind UTC the last hours of the last local day are
   refused (21:00 to 24:00 for a UTC-3 site), and a window starting tomorrow is honoured from the evening before
   (a grant). The refusals are the safe direction, the grants are not. The cases are pinned in
   `TestAssignLabor_InterimUTCDayAgainstTheSiteLocalDay` so that moving to the shift's local date is a deliberate
   change of that test. Carry: the gate takes the shift's local date from the scheduled-shift and site-zone copy,
   and the UTC fallback is removed or narrowed. Expiry is derived from the dates; the absence of an event is not
   expiry.
6. **The copy is asked first, and the source is named.** The gate reads the associate's rows, then the legacy
   list, and reports the side that decided to `qualification_gate_total{source}`: `copy` when the copy qualifies
   (whatever the legacy list holds), `legacy` only when the legacy list alone does, `none` otherwise. So a
   `legacy` count is exactly the work the strangler has left. A failed read of the copy never changes a decision
   the legacy list already makes (the assignment goes through) and is an error, never a silent refusal, when
   nothing else qualifies the associate. When the legacy list decided although the read failed, the observer logs a
   WARN with the associate and the error and counts `qualification_copy_read_failures_total`, so a broken copy is
   visible during the window. There is no audit or log line in `AssignLabor` to extend, so the source is a
   counter.
7. **Observability.** Flat instrument names, which the Prometheus exporter keeps as they are when they end in
   `_total`, so the series a dashboard reads carry the names below: `qualification_copy_messages_total{outcome}`
   (applied, duplicate, stale, tombstoned, poison, retried), `qualification_gate_total{source}`,
   `qualification_case_mismatch_total`, `qualification_copy_read_failures_total`, and the gauge `qualification_copy_last_applied_unixtime` (the Unix time of
   the last message that changed the copy, absent until one has: a point in time, not a lag, so it needs no
   producer clock). The fleet's dotted `workforce.*` style of [ADR 0015](./0015-standard-metrics-convention.md) is
   not used for these five. The names the observer logs are stripped of their control characters.
8. **The legacy surface is deprecated, not removed.** `POST /associates/{id}/certifications` and the
   `certifications` field of the shift-start request are `deprecated: true` in the OpenAPI, with a description that
   names the new owner. Every response of the route, errors and idempotency refusals included, carries
   `Deprecation: true` (the same header the buildings alias answers, [ADR 0035](./0035-sitecode-converges-building-id.md));
   the OpenAPI declares it on the route's responses and, as a reusable `Deprecation` header, on the shared error
   responses the route uses.
   There is no `Link: rel="successor-version"`: no fleet guideline in this repository defines the pattern, and the
   successor is a route of another service. `AssociateCertified` stays an analytics-only event. The MCP and A2A
   `assign_labor` surfaces are untouched: they run the same use case and so the same gate.
9. **The consumed contract is pinned.** workforce-scheduling's `apis/asyncapi.yaml` is copied verbatim from its
   `develop` into `internal/adapters/inbound/kafka/testdata/workforce-scheduling.asyncapi.yaml` and registered in
   `contracts/pinned.json`. The consumer tests run on its own examples (granted, no-expiry, renewed, revoked) and
   check that the channel address, the two type constants and the required `data` fields equal the producer's.
   `apis/asyncapi.yaml` declares the consumed channel and the two messages. The pin was last refreshed from
   workforce-scheduling's `develop` at `b8cfa4e`, when it added the adherence event `ScheduleAdherenceMissed` (key
   `<site>/<scheduled_shift_id>/<associate_id>`, examples `no-show` and `late`) to the same topic and documented the
   attendance events it consumes from this service. Before it the pin followed `df1389d`, when `1860642` added the
   optional `initiated_by` attribution (`agent`, `via`) to `SchedulePublished`, present only when an agent published
   through MCP, with the example `published-by-agent`, and before that `10cd2a8`, which added the roster of a work schedule
   (`SchedulePublished`, `AssociateScheduled`, `AssociateUnscheduled`, keyed by the schedule or the assignment) to
   the same topic, after `548ca9a` added its work-rule policy event (`WorkRulePolicyChanged`, key = the site code),
   and the coverage event `CoverageGapDetected` (key `<site>/<scheduled_shift_id>/<path_id>`) the pin already holds.
   This consumer acts on none of them: they are committed past like the shift events, and a test per producer
   example (the decoder and the consumer, for the work-rule policy and for the roster events) and one over the
   whole channel (a new message has to be consumed or named as ignored) keep that a decision, not an accident.

_Amended 2026-12 (decision 6, the move recommender):_ the move recommender of [ADR 0049](./0049-head-counts-per-process-path.md)
decision 2 runs the same check as `AssignLabor` to count who on a donor path may be assigned to the receiver, and it
now reports the source the same way. It asks the copy first, then the legacy list, and sends the deciding side
(`copy`, `legacy` or `none`) to the same observer, so it counts on `qualification_gate_total{source}` with the same
label values and no new instrument. A failed read of the copy is handled as in decision 6: an error unless the legacy
list already qualifies the person, and then only `qualification_copy_read_failures_total` shows it. The counter now
counts every check of either caller, so one run of the recommender adds a count per person and receiver path it
evaluates; the exit criterion below, `source="legacy"` at 0, is unchanged and now also covers the recommender. Nothing
about the day the window is judged on changed (decision 5).

## The strangler window and the exit criteria of the 410

The window opens when this change is released and `QUALIFICATION_CONSUMER_GROUP` is set. During it both sources
are accepted and the legacy route works as before. A later change may answer `410 Gone` on
`POST /associates/{id}/certifications` and drop the field's effect, when ALL of these hold:

- Every associate certification held here has been granted in workforce-scheduling under the same string (a
  one-off comparison of `associate_shift.certifications` with the copy; a name that differs only by case is a
  defect to fix there, never to fold here), AND no associate holds in the legacy list a name that the copy holds
  revoked: until then a revocation in the owner does not reach an associate who still has the string here (see
  Consequences). When the legacy surface is judged ready, ending the union for revoked names earlier, so that a
  revocation in the owner wins, is a choice for that change.
- The qualification consumer is ON in every environment (`QUALIFICATION_CONSUMER_GROUP` set and the topic
  existing) for the whole observation period: with it off the copy is empty and a 410 would refuse everybody. The
  change that answers 410 makes the group mandatory, a boot error that names the variable, like the labour-plan
  group.
- The gate takes the shift's local date from the scheduled-shift and site-zone copy, so that the window of a
  qualification is judged on the site's local day, as the producer states it, and no longer on the UTC day of the
  clock (decision 5). Until then the exit is judged with the interim limit in mind: a boundary day can differ by
  the site's offset in hours.
- `qualification_gate_total{source="legacy"}` has been 0 for at least one full scheduling cycle of the busiest
  site, and `qualification_case_mismatch_total` has not moved in that time.
- `qualification_copy_last_applied_unixtime` follows the producer's activity (the copy is alive) and the
  `.dlq` topic holds nothing unexplained.
- No caller of the route is left: its request log and the `Deprecation: true` clients are gone, and the agent
  surfaces never offered it.

## Consequences

- An associate qualified through the legacy list stays qualified; one qualified only in workforce-scheduling is
  qualified here as soon as the event arrives. A revocation there removes only the copy's qualification: an associate
  still holding the same string in the legacy list stays qualified until the exit criteria are met.
- A grant spelled `Pick` in workforce-scheduling grants nothing here, with a WARN and a counter. The fix is the
  spelling there, by whoever grants a path-gating qualification (the lower-case `matchPrefix`).
- A database blip never loses a fact: a failed apply is retried, never dead-lettered, and the offset waits. The
  price is that a persistent, unclassified failure holds the partition (and the copy stops moving) until it is
  fixed; `qualification_copy_messages_total{outcome="retried"}` rising, the WARN lines and a frozen
  `qualification_copy_last_applied_unixtime` are how it shows.
- Two required rows of the release: the topic `warehouse.workforce-scheduling.events` (and its `.dlq`) must exist
  before `QUALIFICATION_CONSUMER_GROUP` is set, and the group id is a new value to set in the deployment values
  (suggested `workforce-management-qualifications`). Until then nothing consumes and nothing changes.
- A dead letter whose topic does not exist yet stops the consumer once and the pod restarts, like the other
  consumers; creating the `.dlq` topic with the first one avoids it.
- `associate_qualifications` holds a person's qualification dates, keyed by an opaque id; there is no delete.
  Erasure is an owner decision in workforce-scheduling (its ADR 0010 decision 11) and would need a published fact
  for this copy.
- `qualification_consumed_events` grows by one row per applied or stale message and has no retention yet, as
  `labour_plan_consumed_events`; the housekeeping sweeper does not own it.

## Release checklist and carries

No release-checklist file exists in this repository, so the rows live here; they are the changes a release of
this record needs and what is left for later.

| Row | Where | State |
|---|---|---|
| Create `warehouse.workforce-scheduling.events` and `warehouse.workforce-scheduling.events.dlq` | platform / warehouse-infra | before `QUALIFICATION_CONSUMER_GROUP` is set |
| Set `qualification.consumerGroup` (suggested `workforce-management-qualifications`) in the target environment's chart values | deployment values | empty keeps the consumer off |
| Apply migration 000007 (runs with the existing migration job) | release | unshipped until released, edited in place until then |
| Build `system/<version>/` after the release | `system-assets-release` | the overlay entry is already in the repository |
| **Carry:** the gate takes the shift's local date from the scheduled-shift / site-zone copy | a later change | replaces the interim UTC day (decision 5) |
| **Carry:** flip `QUALIFICATION_CONSUMER_GROUP` to mandatory, answer 410 | the change that meets the exit criteria | after every criterion above holds |

## Related

- [ADR 0003](./0003-certification-gated-single-active-assignment.md) and
  [ADR 0009](./0009-hazmat-certification-via-existing-path-gating.md): the gate and the name convention.
- [ADR 0013](./0013-process-path-catalogue-validation.md): the catalogue's `matchPrefix` the gate resolves.
- [ADR 0043](./0043-propose-heads-from-the-published-labour-plan.md) and
  [ADR 0045](./0045-group-consumers-wait-for-their-topics-before-joining.md): the consumer this one mirrors.
- workforce-scheduling's ADR 0010 (decision 4 and its carry for this consumer) and ADR 0011 (the events).
