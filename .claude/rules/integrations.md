---
paths:
  - "internal/adapters/**/kafka/**"
  - "internal/adapters/outbound/events/**"
  - "apis/asyncapi*"
  - "internal/adapters/outbound/**"
---

# Integrations — outbound clients, process-path catalogue, events, CORS

## Outbound HTTP clients (`internal/application/ports/ports.go`)

- **`MeasuredRateClient`** (ADR-0012) — queries `labor-performance` for a
  real, measured mean task duration per path, so `ProposePathPlan` can
  propose headcount against reality instead of always requiring a
  caller-supplied `plannedRate`. **Fail-open**: any failure (unreachable
  service, malformed response, genuinely no data yet) collapses to the
  single sentinel `ErrMeasuredRateUnavailable`, and the use case falls back
  to the caller-supplied rate. Selected via `LABOR_PERFORMANCE_MODE`
  (`kafka-cache`|`http`, default `kafka-cache`; `permissive` is a boot error,
  ADR-0038) and `LABOR_PERFORMANCE_BASE_URL` (http mode, the REST rollback).
  `kafka-cache` (ADR-0019) swaps the HTTP call for
  `outbound/laborperformancecache`: an in-memory cache fed by
  `warehouse.labor-performance.events` (`TaskPerformanceRecorded`), replayed
  from the earliest offset under a per-process-unique consumer group, with a
  60s `WaitReady` gate at boot. Requires `KAFKA_BROKERS` (always required).
- **`IdleShareClient`** (ADR-0020) — the observed idle share per path's task
  type. **Only `kafka-cache` provides one**; `http` leaves it nil.
  `GetStaffingGap` surfaces it as `observedIdlePct`; `ProposePathPlan` trims
  the proposal when it exceeds `IDLE_SHARE_TRIM_THRESHOLD` (default 0.30).
  Fail-open via `ErrIdleShareUnavailable` (surface nothing / trim nothing).
- **`InstalledCapacityClient`** (ADR-0014 + its addendum) — queries
  `fulfillment-execution` (`GET /capacity/{capability}`) for the real, live
  count of registered stations holding a **capability** (`shared.Capability`,
  never a `PathId`), so `CommitShiftPlan` enforces `plannedHeads` against
  physical reality, not just a caller-supplied `installedStations` count.
  `CommitShiftPlan` resolves each line's path through `PathCatalogue.Lookup`
  to its `requiredCapabilities` and uses the MIN station count across them
  (a station must hold all of them to serve the path). fulfillment-execution
  matches the capability string exactly and stations register lower-case
  (`pick`), so sending the canonical path id (`PICK`) would count 0 — never
  cast a `PathId` to a `Capability`. An undeclared path is `400
  unknown-path-id`; a path declaring no capabilities gets a 0 ceiling
  (fail-closed). `CommitShiftPlan.Catalogue` is required. **Fail-LOUD**
  (unlike the measured-rate client): any failure collapses to
  `ErrInstalledCapacityUnavailable` and the ENTIRE commit is rejected (503,
  `installed-capacity-unavailable`) with no fallback, since a commit mutates
  real state. A real `0` capacity is a valid answer, not an error — any
  `plannedHeads > 0` for that path is then rejected (409,
  `exceeds-installed-capacity`). Selected via `INSTALLED_CAPACITY_MODE`
  (`http`|`permissive`, default `permissive` — but permissive here means
  fail-loud-always, the opposite sense of the measured-rate default; this REST
  sync edge is NOT covered by ADR-0038, follow-up) and
  `FULFILLMENT_EXECUTION_BASE_URL`.

Both interfaces deliberately expose only one error sentinel each: the use
case has exactly one handling branch per client and never needs to
distinguish failure subtypes.

## Process-path catalogue (ADR-0013)

`internal/domain/pathcatalog` models the fleet's declared process-path
catalogue: which path families are declared and what capabilities each
requires. Lookup is a **case-insensitive prefix match**, not exact — real
`path_id` values carry a station/zone/scenario suffix (e.g. `pick-zone-a`
matches the declared prefix `pick`). This package mirrors
`fulfillment-execution`'s and `wes-work-planning`'s own pathcatalog packages
byte-for-byte in matching semantics, since all three read the same
published-language file (`warehouse-infra/config/process-paths/*.yaml`).

- `outbound/kafkacatalog` — the ONLY catalogue source (ADR-0030, ADR-0038:
  the `filecatalog` adapter and `PATH_CATALOGUE_FILE` were removed;
  `PATH_CATALOGUE_SOURCE` unset or `kafka`, `file` is a boot error). It
  replays
  `process-path-management`'s `warehouse.process-path-management.events`
  (`ProcessPathCreated`/`Updated`/`Deactivated`) from the earliest offset under
  a per-process consumer group, and blocks boot up to 60s (`WaitReady`).
  Requires `KAFKA_BROKERS`.

## Kafka integration events + transactional outbox (ADR-0004, ADR-0016)

This service publishes `ShiftPlanCommitted` (and, ADR 0046, the attendance
events `AssociateShiftStarted` / `AssociateShiftEnded`, one message each keyed
by the associate id with an optional `site_code`) to the shared warehouse-systems
Kafka broker; `wes-work-planning` projects it into its own
`LaborPlanObserved` read model, keyed by `path_id`, and `warehouse-planning`'s
labor-capacity consumer (group `warehouse-planning-labor-capacity`) registers
it as a labor capacity constraint. On the consuming side, the two cache feeds
above (`kafkacatalog`, `laborperformancecache`) never write to Postgres; the
third inbound topic, warehouse-planning's `warehouse.warehouse-planning.events`,
feeds the durable labour-plan consumer (`inbound/kafka.LabourPlanConsumer`,
ADR 0043): stable group `LABOUR_PLAN_CONSUMER_GROUP` (REQUIRED, no default,
chart `labourPlan.consumerGroup`), only `LabourPlanCommitted` acted on, claim
on the CloudEvents id (`labour_plan_consumed_events`) + version-guarded upsert
of `labour_requirements` in one unit of work, poison messages dead-lettered to
`<topic>.dlq`. Only cmd/workforce runs it; cmd/mcp and cmd/a2a read the copy.
Its contract is the pinned copy of warehouse-planning's AsyncAPI
(`internal/adapters/inbound/kafka/testdata/warehouse-planning.asyncapi.yaml`).

A fourth inbound topic, workforce-scheduling's `warehouse.workforce-scheduling.events`,
feeds the durable qualification consumer (`inbound/kafka.QualificationConsumer`,
ADR 0047): stable group `QUALIFICATION_CONSUMER_GROUP` (OPTIONAL, unset = the
consumer is off; chart `qualification.consumerGroup`, empty by default), only
`QualificationGranted` and `QualificationRevoked` acted on, claim on the
CloudEvents id (`qualification_consumed_events`) + version-guarded upsert of
`associate_qualifications` (highest version per associate AND name; a revoke
that arrives first is a tombstone) in one unit of work, poison dead-lettered to
`<topic>.dlq`. Poison is a message that breaks the contract (names and ids are
1-64 bytes of text without control characters, v1 dataschema of its own type,
subject = associate id) or a write the store refuses for the data (SQLSTATE
class 22/23); a database blip is retried with a capped backoff and never
dead-lettered. Names are compared byte for byte, never folded. Only cmd/workforce
runs it; cmd/mcp and cmd/a2a read the copy through the AssignLabor gate. Its
contract is the pinned copy of workforce-scheduling's AsyncAPI
(`internal/adapters/inbound/kafka/testdata/workforce-scheduling.asyncapi.yaml`).

The same topic feeds a second durable consumer on a group of its own
(`inbound/kafka.WorkRuleConsumer`, ADR 0051): `WORK_RULE_CONSUMER_GROUP` (OPTIONAL,
unset = off; chart `workRule.consumerGroup`, empty by default), only
`WorkRulePolicyChanged` acted on, claim on the CloudEvents id
(`work_rule_consumed_events`) + version-guarded upsert of `site_work_rule_policy`
(highest version per site, the site byte for byte) in one unit of work; poison
includes a `max_shift_minutes` outside the producer's 60..960. The per-shift hours
cap of `AssignLabor`, `EndAssociateShift` and `CommitShiftPlan` comes from that copy
when it holds the site (even when larger), else from `MAX_HOURS_PER_SHIFT`, the
fallback (`usecases.WorkRuleCap`). cmd/mcp and cmd/a2a only read the copy.

- **Topic**: `warehouse.workforce.events`. **Broker**: `KAFKA_BROKERS`
  (REQUIRED, no default: the service does not boot without it, ADR-0038; the
  fleet's shared broker in the `warehouse-infra` kind cluster, or this repo's
  `docker-compose.yml`, which runs Postgres 16 and a single-node Kafka).
- **Selection**: none. There is no log publisher; `EVENT_PUBLISHER` survives
  only for chart/infra compatibility (unset or `kafka`; `log` is a boot error).
- **Delivery** (ADR-0016, transactional outbox): always, the use case inserts
  the already-encoded message(s) for BOTH the
  integration topic and the analytics topic into the `outbox_events` table
  inside the SAME Postgres transaction as the aggregate. A relay goroutine in
  `cmd/workforce` drains that table onto Kafka every `OUTBOX_RELAY_INTERVAL`
  (default `1s`; a full batch is followed immediately by another pass). The
  store and the topics therefore cannot diverge — delivery is at-least-once,
  per-key ordered.
- **Fan-out**: a `ShiftPlan` has multiple `PathPlan` lines — `CommitShiftPlan`
  with 3 lines publishes 3 Kafka messages, one per line, each carrying that
  line's `planned_heads`/`planned_rate`/`planned_hours` plus the plan's
  `site_code` (same value as the deprecated `building_id`, which is still
  published) and `shift_id`. Consumers must expect N messages per commit.
- **Envelope**: CloudEvents 1.0, MANDATORY, structured content mode, for
  every message produced or consumed (ADR-0026). No flat envelope, no
  dual-read/write, no envelope toggle. Build/decode only through
  `internal/adapters/kafka/cloudevents` (`New`/`Decode`/`ContentTypeHeader`,
  on `github.com/cloudevents/sdk-go/v2/event`); every produced message carries
  `content-type: application/cloudevents+json; charset=UTF-8` next to the
  trace headers:

```json
{
  "specversion": "1.0",
  "id": "uuid-v4",
  "source": "/warehouse/workforce-management",
  "type": "com.warehouse.wes.workforce-management.shiftplan.ShiftPlanCommitted",
  "subject": "bldg-1/shift-1",
  "datacontenttype": "application/json",
  "dataschema": "urn:warehouse:workforce-management:events:ShiftPlanCommitted:v1",
  "time": "2026-08-21T22:00:00Z",
  "data": {
    "site_code": "bldg-1",
    "building_id": "bldg-1",
    "shift_id": "shift-1",
    "path_id": "pack",
    "planned_heads": 3,
    "planned_rate": 30,
    "planned_hours": 24
  }
}
```

`id` is a UUID v4 minted once per message at Encode time (each fanned-out
line gets its own) and persisted with the outbox row, so a relay retry
republishes the same id. `subject` is the aggregate id — for
`ShiftPlanCommitted` the ShiftPlan id `<siteCode>/<shiftId>` (unchanged on the
wire: its first segment IS the site code, formerly called the building id),
identical to the Kafka key. `time` is the domain occurred-at, UTC. `dataschema` is
`...:events:...` on the integration topic and `...:analytics:...` on the
analytics topic. Consumers dispatch on the FULL `type`, ignore unknown types,
dedupe on `id`, and DLQ (analytics projector, labour-plan consumer) or
WARN-and-skip (catalogue / labor-performance caches) any message that fails CloudEvents validation.

The **full CloudEvents domain-event catalog** (all ten events, reverse-DNS
`type` naming `com.warehouse.wes.workforce-management.<entity>.<EventName>`)
lives in `apis/asyncapi.yaml`. Only `ShiftPlanCommitted` and the two attendance
events `AssociateShiftStarted` / `AssociateShiftEnded` (ADR 0046) are on the
integration topic; all ten are on the analytics topic. Keep `apis/asyncapi.yaml` and
`docs/docs/ecosystem/integration.md` (the narrative counterpart) in sync when
the publication set changes.

## CORS

`go-chi/cors` middleware is enabled on every route, allowing
`CORS_ALLOWED_ORIGINS` (env, default
`http://localhost:5173,http://localhost:5185` — the `warehouse-console`
shell and this service's own `workforce-mfe` remote). This service is not
part of the fleet's cross-service Order Lifecycle read model — CORS exists
solely for `workforce-mfe` (see rules/frontend.md).
