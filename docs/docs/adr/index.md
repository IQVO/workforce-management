---
id: index
slug: /adr
title: Architecture Decision Records
sidebar_label: About ADRs
sidebar_position: 1
description: Why these records exist, the template they follow, and how to propose a new one.
---

# Architecture Decision Records

An **Architecture Decision Record** captures one architecturally significant
decision: the forces that produced it, the decision itself, and what it costs.
Not a design document, not a spec — a record of a choice, written once, never
edited after acceptance.

## Why they exist

Code shows *what* was built. Git history shows *when*. Neither reliably shows
*why*, and "why" is what determines whether a future change is safe.

Two examples from this repo where the reasoning is genuinely non-obvious from
the code:

- `LaborAssignment` is keyed by `AssociateId`, not by an `AssignmentId`. Reading
  the aggregate, that looks like a modelling shortcut. It is the mechanism that
  makes "exactly one active assignment per associate" structurally
  impossible to violate. Without
  [ADR 0003](./0003-certification-gated-single-active-assignment.md), a future
  refactor to "proper" per-assignment identity would silently downgrade a hard
  invariant into a hopeful query.
- There is no `taskId` anywhere in this service. That reads as incompleteness.
  It is [ADR 0002](./0002-stop-at-the-path-boundary.md), and it is the most
  consequential decision in the codebase.

## The template

These records use [Michael Nygard's
format](https://cognitect.com/blog/2011/11/15/documenting-architecture-decisions),
the de facto standard: one Markdown file per decision, numbered `0001-`,
`0002-`, …, with five sections.

```markdown
# NNNN. Short noun phrase naming the decision

## Status
Proposed | Accepted | Deprecated | Superseded by [ADR-NNNN](./nnnn-....md)

## Context
The forces at play: technical, organisational, domain. Written in
value-neutral language — describe the situation, do not argue for the
outcome yet.

## Decision
"We will ..." — active voice, one clear choice.

## Consequences
What becomes easier, what becomes harder, what is now true that was not
before. Include the costs. An ADR with only benefits is marketing.
```

Records are **immutable once accepted**. A decision that no longer holds is not
edited — it is marked `Superseded by ADR-NNNN`, and the new record explains what
changed.

## Proposing a new one

1. Copy the template above into `docs/docs/adr/NNNN-short-title.md`, taking the
   next free number.
2. Write it with status `Proposed`.
3. Add it to the `Architecture Decision Records` category in
   `docs/sidebars.ts`.
4. Open a pull request. The discussion happens on the PR, not in the document.
5. On merge, flip the status to `Accepted`.

If a decision turns out to be wrong, write a new ADR that supersedes it. Do not
quietly delete the old one — the fact that it was tried is itself information.

## The records

| # | Title | Status |
| --- | --- | --- |
| [0001](./0001-hexagonal-ports-and-adapters.md) | Hexagonal (ports and adapters) architecture | Accepted |
| [0002](./0002-stop-at-the-path-boundary.md) | Stop at the path boundary — no associate-to-task link | Accepted |
| [0003](./0003-certification-gated-single-active-assignment.md) | Certification-gated assignment with exactly one active assignment per associate | Accepted |
| [0004](./0004-kafka-integration-events-and-cloudevents-catalog.md) | Kafka for integration events, with a CloudEvents catalog ahead of the wire format | Accepted; envelope superseded by [0026](./0026-cloudevents-mandatory-event-envelope.md) |
| [0005](./0005-rfc-7807-problem-details.md) | RFC 7807 Problem Details for every error response | Accepted |
| [0006](./0006-godog-bdd-acceptance-tests.md) | godog acceptance specs driven through the real HTTP surface | Accepted |
| [0007](./0007-arch-go-architecture-fitness-tests.md) | arch-go fitness tests to make the layering rule executable | Accepted |
| [0008](./0008-mcp-inbound-adapter.md) | Model Context Protocol as an inbound adapter, not a new service | Accepted; auth/static-bearer sections superseded by [0018](./0018-remove-fleet-rest-identity.md) |
| [0009](./0009-hazmat-certification-via-existing-path-gating.md) | Hazmat handling via the existing path-name-equals-certification-name gate | Accepted; superseded in part by [0013](./0013-process-path-catalogue-validation.md) |
| [0010](./0010-analytical-data-product.md) | Per-service analytical data product (report) via a separate analytics topic | Accepted; Envelope v1 superseded by [0026](./0026-cloudevents-mandatory-event-envelope.md) |
| [0011](./0011-adopt-fleet-mfe-console-architecture.md) | Adopt the fleet-wide micro-frontend console architecture (workforce-mfe) | Accepted; deferred all-paths endpoint recorded in [0029](./0029-all-paths-staffing-gap-endpoint.md) |
| [0012](./0012-measured-rate-feed-for-propose-path-plan.md) | Close-the-loop measured rate feed from labor-performance into ProposePathPlan | Accepted |
| [0013](./0013-process-path-catalogue-validation.md) | Process-path catalogue validation, mirroring fulfillment-execution's ADR-0017 | Accepted |
| [0014](./0014-installed-capacity-ceiling.md) | Live installed-capacity ceiling on CommitShiftPlan, sourced from fulfillment-execution | Accepted |
| [0015](./0015-standard-metrics-convention.md) | Standard metrics convention across the fleet | Accepted |
| [0016](./0016-transactional-outbox.md) | Transactional outbox feeding both Kafka topics from one table | Accepted; relay retry amended by [0036](./0036-outbox-relay-attempt-cap.md) |
| [0017](./0017-adopt-fleet-rest-identity.md) | Adopt the fleet REST identity — static bearer keys with read/read-write scopes | Superseded by [0018](./0018-remove-fleet-rest-identity.md) |
| [0018](./0018-remove-fleet-rest-identity.md) | Remove the fleet REST identity layer (revert ADR-0017) | Accepted |
| [0019](./0019-labor-performance-cache-consumer.md) | Replace the synchronous labor-performance MeasuredRateClient with an event-fed local cache | Accepted |
| [0020](./0020-idle-share-staffing-signal.md) | Consume labor-performance's idle-share signal for staffing surfacing and proposal trim | Accepted |
| [0021](./0021-optimistic-concurrency-version-column.md) | Optimistic concurrency (version column) on AssociateShift and LaborAssignment | Accepted |
| [0022](./0022-resilience-circuit-breakers-retry-dlq-shutdown.md) | Per-dependency circuit breakers, read-only retry, Kafka DLQ, and graceful shutdown hardening | Accepted |
| [0023](./0023-kafka-integration-producer-partition-key.md) | Key the integration Kafka publisher by ShiftPlan aggregate id | Accepted |
| [0024](./0024-horizontal-autoscaling-and-pgxpool-tuning.md) | Per-workload HorizontalPodAutoscaler and pgxpool MaxConns/statement_timeout tuning | Accepted |
| [0025](./0025-migrations-direct-postgres-connection.md) | Run golang-migrate against a direct Postgres connection, not PgBouncer | Accepted |
| [0026](./0026-cloudevents-mandatory-event-envelope.md) | CloudEvents 1.0 as the mandatory event envelope | Accepted |
| [0027](./0027-idempotency-key-middleware.md) | Transactional Idempotency-Key middleware on the creation POSTs | Accepted |
| [0028](./0028-housekeeping-sweeper-idempotency-keys-and-outbox.md) | Housekeeping sweeper for idempotency keys and published outbox rows | Accepted |
| [0029](./0029-all-paths-staffing-gap-endpoint.md) | All-paths staffing-gap list endpoint for a building/shift | Accepted |
| [0030](./0030-kafka-sourced-process-path-catalogue.md) | Kafka-sourced process-path catalogue (PATH_CATALOGUE_SOURCE=kafka) | Accepted |
| [0031](./0031-kafka-writer-durability.md) | Kafka writer durability: RequireAll acks and a 10ms batch timeout | Accepted |
| [0032](./0032-bootretry-first-outbound-dial.md) | Boot-time retry for the first outbound dial (Istio sidecar warm-up) | Accepted |
| [0033](./0033-docs-audit-corrections-2026-10.md) | Corrections from the 2026-10-05 docs audit (idempotent-request atomicity, measured-rate unit, idle-share naming, /readyz) | Accepted |
| [0034](./0034-site-scoped-staffing-gap.md) | Site-scoped staffing gap (optional canonical siteCode) | Accepted |
| [0035](./0035-sitecode-converges-building-id.md) | siteCode is the canonical name of the ShiftPlan key; buildingId is a deprecated alias | Accepted |
| [0036](./0036-outbox-relay-attempt-cap.md) | The outbox relay stops claiming a row after OUTBOX_MAX_ATTEMPTS failures | Accepted |
| [0037](./0037-reports-api-openapi-contract.md) | The reports binary's routes are specified in apis/openapi-reports.yaml | Accepted |
| [0038](./0038-postgres-and-kafka-are-the-only-runtime.md) | Postgres and Kafka are the only runtime (no in-memory, log, file-catalogue or permissive mode) | Accepted; supersedes the fallbacks of [0008](./0008-mcp-inbound-adapter.md), [0013](./0013-process-path-catalogue-validation.md), [0016](./0016-transactional-outbox.md), [0019](./0019-labor-performance-cache-consumer.md) and [0030](./0030-kafka-sourced-process-path-catalogue.md) |
| [0039](./0039-a2a-inbound-adapter.md) | A2A inbound adapter (third driving adapter): two curated skills, `staffing_status` (read) and `assign_labor` (write), over the same use cases as REST and MCP; message-only, problems answered in-band, delegation only (facts stay on Kafka via the outbox) | Accepted |
| [0040](./0040-adopt-the-fleet-rest-api-guideline.md) | Adopt the fleet REST API guideline: noun routes (`shift-starts`, `shift-ends`, `break-starts`, `break-ends`, `plan-proposals`), every POST idempotent (global key, 409 `idempotency-key-reused`, `Idempotency-Replayed`), keyset-paged `{items,nextCursor}` collections | Accepted |
| [0041](./0041-agent-authority-levels-and-attributable-assignments.md) | Agent authority levels and attributable assignments: every MCP tool and A2A skill declares one level (`L1` to `L3` here; `com.warehouse/authority` meta, `authority:L<n>` tag), the MCP server is stateless (serves the 2026-07-28 revision), and an agent-initiated `assign_labor` stamps an additive `initiated_by` on `LaborAssigned` / `LaborReassigned` | Accepted |
| [0042](./0042-idempotency-key-wire-pattern.md) | The `IdempotencyKey` pattern describes the header as sent (the key, then optional trailing HTTP whitespace that the stack drops); `validIdempotencyKey` enforces the key exactly (1-128 printable ASCII, visible first and last character) | Accepted; amends [0040](./0040-adopt-the-fleet-rest-api-guideline.md) and [0027](./0027-idempotency-key-middleware.md) |
| [0043](./0043-propose-heads-from-the-published-labour-plan.md) | Local copy of warehouse-planning's `LabourPlanCommitted`; `ProposePathPlan` without a charge proposes the required heads (`rateSource: labour-plan`); staffing-gap and committed lines show `requiredHeads`; the charge-based proposal stays, deprecated | Accepted; extends [0012](./0012-measured-rate-feed-for-propose-path-plan.md) and [0029](./0029-all-paths-staffing-gap-endpoint.md) |
| [0044](./0044-idempotency-replay-classes.md) | Every problem type has an idempotency replay class (FINAL/OUTCOME/RETRYABLE) declared on its catalogue entry; a RETRYABLE refusal is not stored — the key is released and a retry executes; no OUTCOME entry can exist in this savepoint store | Accepted; amends [0027](./0027-idempotency-key-middleware.md) |
| [0045](./0045-group-consumers-wait-for-their-topics-before-joining.md) | The analytics consumer and the labour-plan consumer wait for their topic (`warehouse.workforce.analytics`, `warehouse.warehouse-planning.events`) to exist before building their reader and joining their group (kafka-go joins inside `NewReader`; a topic missing then is never picked up): metadata poll, 250 ms to 5 s backoff, no upper bound, clean cancel, never creates the topic, `/readyz` unchanged; the two replay caches fail closed before any join and are not sites; red-first integration test | Accepted |
| [0046](./0046-attendance-events-on-the-integration-topic.md) | `AssociateShiftStarted` and `AssociateShiftEnded` are also published on `warehouse.workforce.events`, one message each, key and subject = the associate id, `data` = `{associate_id, site_code?}` with `site_code` omitted when the site is unknown; the two domain events gain a `SiteCode`; analytics payloads unchanged; no shift key (a roster entry has none) | Accepted; amends the "only `ShiftPlanCommitted`" statements of [0010](./0010-analytical-data-product.md) and [0016](./0016-transactional-outbox.md) |
| [0047](./0047-associate-qualifications-as-a-local-copy.md) | Local, version-guarded copy of workforce-scheduling's `QualificationGranted` and `QualificationRevoked` (case-exact names, revoke-first tombstone, consumer off until `QUALIFICATION_CONSUMER_GROUP` is set); `AssignLabor` accepts the union of the copy and the legacy certification list; `POST /associates/{id}/certifications` and the shift-start `certifications` field are deprecated, with the strangler window and the exit criteria of the later 410 | Accepted; extends [0003](./0003-certification-gated-single-active-assignment.md) and [0009](./0009-hazmat-certification-via-existing-path-gating.md) |
| [0048](./0048-fleet-observability-standard-v2.md) | Fleet observability standard v2: one HTTP chain, traced clients, producer and consumer spans, bounded MCP and A2A span names, no associate id in logs or spans | Accepted; extends [0015](./0015-standard-metrics-convention.md) |
| [0049](./0049-head-counts-per-process-path.md) | Head counts per process path: an optional sampler (`PATH_HEADCOUNT_INTERVAL`, off by default) publishes `PathHeadcountSampled` per (site, path) on `warehouse.workforce.events`, counts only, with a per-key version | Accepted; extends [0046](./0046-attendance-events-on-the-integration-topic.md) |
| [0051](./0051-site-work-rule-policy-copy-max-hours-fallback.md) | Local, version-guarded copy of workforce-scheduling's `WorkRulePolicyChanged` (the longest shift of a site, on its own consumer group `WORK_RULE_CONSUMER_GROUP`, off until set); `AssignLabor`, `EndAssociateShift` and `CommitShiftPlan` take their hours cap from the site's policy when one is held, even when larger than the default, within the producer's 60..960 minutes (anything else is dead-lettered), and from `MAX_HOURS_PER_SHIFT` otherwise and for an associate with no `siteCode`; the variable is the documented fallback and stays | Accepted; extends [0047](./0047-associate-qualifications-as-a-local-copy.md) |
