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

Accepted (2026-12-23). Strangler step 1: consume, store, union in the gate, deprecate. Nothing is removed and no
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
   end before it, and a tombstone with no window. The id claim is `qualification_consumed_events`, in the same
   transaction as the save, like `labour_plan_consumed_events`.
2. **Apply rules** (`RecordQualification`, `qualification.Record.Supersedes`). Dedupe on the CloudEvents `id`.
   Per associate AND name the highest `version` wins; an equal or lower version is a no-op, and the store repeats
   the guard in the upsert (`WHERE version < EXCLUDED.version`). The `version` belongs to the producer's whole
   profile, so a lower-versioned grant of another name is still news and the versions received are not
   consecutive. A `QualificationRevoked` for a name never seen is stored as a tombstone at its version: a later
   grant of a lower or equal version is refused, a higher one grants again. The outcomes are `applied`,
   `duplicate`, `stale`, `tombstoned`.
3. **The consumer** (`inbound/kafka.QualificationConsumer`) mirrors the labour-plan consumer: topic wait
   ([ADR 0045](./0045-group-consumers-wait-for-their-topics-before-joining.md)), earliest offset on a new group,
   bounded retry of the unit of work, commit after handling, only `cmd/workforce` runs it. It acts on the full
   types `com.warehouse.wms.workforce-scheduling.associate.QualificationGranted` and `...QualificationRevoked`
   (the producer's subdomain segment is `wms`) and commits past every other type of the topic. The names are never
   trimmed, folded or normalised. **Poison**: a message that is not a valid CloudEvent or breaks the contract
   (missing associate or name, version below 1, a grant without a valid `valid_from`, an inverted window) goes to
   `<topic>.dlq` with error headers, is counted as `poison` and committed past; it never stops the loop and never
   blocks the partition. A failure to write the dead letter stops `Run`, as everywhere in this repo.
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
   or a name in the label), so the silent case is visible; it changes no decision. The day is the UTC day of the
   clock, the producer's own rule for the same comparison (its ADR 0010 decision 8): a site-local day would need
   the site's zone, which this context does not hold, and the two differ for a few hours around midnight.
   Expiry is derived from the dates; the absence of an event is not expiry.
6. **The copy is asked first, and the source is named.** The gate reads the associate's rows, then the legacy
   list, and reports the side that decided to `qualification_gate_total{source}`: `copy` when the copy qualifies
   (whatever the legacy list holds), `legacy` only when the legacy list alone does, `none` otherwise. So a
   `legacy` count is exactly the work the strangler has left. A failed read of the copy never changes a decision
   the legacy list already makes (the assignment goes through; only the observation is lost) and is an error,
   never a silent refusal, when nothing else qualifies the associate. There is no audit or log line in `AssignLabor`
   to extend, so the source is a counter.
7. **Observability.** Flat instrument names, which the Prometheus exporter keeps as they are when they end in
   `_total`, so the series a dashboard reads carry the names below: `qualification_copy_messages_total{outcome}`
   (applied, duplicate, stale, tombstoned, poison), `qualification_gate_total{source}`,
   `qualification_case_mismatch_total`, and the gauge `qualification_copy_last_applied_unixtime` (the Unix time of
   the last message that changed the copy, absent until one has: a point in time, not a lag, so it needs no
   producer clock). The fleet's dotted `workforce.*` style of [ADR 0015](./0015-standard-metrics-convention.md) is
   not used for these four.
8. **The legacy surface is deprecated, not removed.** `POST /associates/{id}/certifications` and the
   `certifications` field of the shift-start request are `deprecated: true` in the OpenAPI, with a description that
   names the new owner. Every response of the route, errors and idempotency refusals included, carries
   `Deprecation: true` (the same header the buildings alias answers, [ADR 0035](./0035-sitecode-converges-building-id.md)).
   There is no `Link: rel="successor-version"`: no fleet guideline in this repository defines the pattern, and the
   successor is a route of another service. `AssociateCertified` stays an analytics-only event. The MCP and A2A
   `assign_labor` surfaces are untouched: they run the same use case and so the same gate.
9. **The consumed contract is pinned.** workforce-scheduling's `apis/asyncapi.yaml` is copied verbatim from its
   `develop` into `internal/adapters/inbound/kafka/testdata/workforce-scheduling.asyncapi.yaml` and registered in
   `contracts/pinned.json`. The consumer tests run on its own examples (granted, no-expiry, renewed, revoked) and
   check that the channel address, the two type constants and the required `data` fields equal the producer's.
   `apis/asyncapi.yaml` declares the consumed channel and the two messages.

## The strangler window and the exit criteria of the 410

The window opens when this change is released and `QUALIFICATION_CONSUMER_GROUP` is set. During it both sources
are accepted and the legacy route works as before. A later change may answer `410 Gone` on
`POST /associates/{id}/certifications` and drop the field's effect, when ALL of these hold:

- Every associate certification held here has been granted in workforce-scheduling under the same string (a
  one-off comparison of `associate_shift.certifications` with the copy; a name that differs only by case is a
  defect to fix there, never to fold here).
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

## Related

- [ADR 0003](./0003-certification-gated-single-active-assignment.md) and
  [ADR 0009](./0009-hazmat-certification-via-existing-path-gating.md): the gate and the name convention.
- [ADR 0013](./0013-process-path-catalogue-validation.md): the catalogue's `matchPrefix` the gate resolves.
- [ADR 0043](./0043-propose-heads-from-the-published-labour-plan.md) and
  [ADR 0045](./0045-group-consumers-wait-for-their-topics-before-joining.md): the consumer this one mirrors.
- workforce-scheduling's ADR 0010 (decision 4 and its carry for this consumer) and ADR 0011 (the events).
