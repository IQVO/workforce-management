---
id: 0051-site-work-rule-policy-copy-max-hours-fallback
slug: /adr/0051-site-work-rule-policy-copy-max-hours-fallback
title: 0051. Site work-rule policy copy; MAX_HOURS_PER_SHIFT is the fallback
sidebar_label: 51. Site work-rule policy copy
sidebar_position: 52
description: "ADR 0051: workforce-scheduling owns the work rules of a site; this context keeps a version-guarded local copy of the longest shift from its WorkRulePolicyChanged events and resolves the per-shift hours cap of AssignLabor, EndAssociateShift and CommitShiftPlan from it. The policy is authoritative when present, even when larger than the environment default, within the producer's own 60..960 minutes; MAX_HOURS_PER_SHIFT stays as the fallback for a site with no policy and for an associate with no siteCode. The consumer is off until WORK_RULE_CONSUMER_GROUP is set."
---

# 51. Site work-rule policy copy; `MAX_HOURS_PER_SHIFT` is the fallback

## Status

Accepted (2026-12-27). Second step of the work-rule strangler, after the qualification copy of
[ADR 0047](./0047-associate-qualifications-as-a-local-copy.md): consume, store, resolve, demote. Nothing is removed. With
the consumer off, or with no policy for a site, every use case behaves exactly as before. It extends
[ADR 0014](./0014-installed-capacity-ceiling.md) and
[ADR 0035](./0035-sitecode-converges-building-id.md) (the plan key is the site) without editing them.

## Context

`MAX_HOURS_PER_SHIFT` (default `8.0`, hours) is read by three binaries (`cmd/workforce`, `cmd/mcp`, `cmd/a2a`) and
injected into three use cases: `AssignLabor` and `EndAssociateShift` log the closed interval against it
(`AssociateShift.LogHours`, `ErrMaxHoursExceeded`), and `CommitShiftPlan` bounds `plannedHours <= plannedHeads x cap`
per line (`ErrPlannedHoursExceedCapacity`). It is the only source today, and it is one number for every site.

`workforce-scheduling` owns the work rules of a site. Its ADR 0012 gives one policy per site, replaced and never
removed, with `max_shift_minutes` (60 to 960, the ceiling of its shift calendar) and four values this context does not
use, published as `WorkRulePolicyChanged` on `warehouse.workforce-scheduling.events` (key and subject the site code,
the full state, a `version` that rises by one per effective change). Its ADR 0004 decided that this context keeps a
copy of the site policy and keeps the environment variable as the fallback. Fleet rules forbid a call to a sibling for
this, so the cap is resolved from a local copy.

## Decision

1. **A local copy, `site_work_rule_policy` (migration 000010).** One row per site: `site` (`TEXT COLLATE "C"`, 1 to 64
   bytes, so Go, the in-memory twin and a Debian Postgres key it by bytes), `max_shift_minutes` (CHECK 60..960),
   `version` (CHECK >= 1). Only the value this context reads is copied; `min_rest_minutes`, `max_weekly_minutes`,
   `max_consecutive_days`, `publish_notice_days` and `occurred_at` are required by the producer and deliberately not
   read or kept (a contract test names them, so a field that becomes used has to leave that list). The id claim is
   `work_rule_consumed_events`, in the same transaction as the save, like `qualification_consumed_events`.
2. **Apply rules** (`RecordWorkRulePolicy`, `workrule.Policy.Supersedes`). Dedupe on the CloudEvents `id`. Per site the
   highest `version` wins; an equal or lower version is a no-op, and the store repeats the guard in the upsert
   (`WHERE version < EXCLUDED.version`). The outcomes are `applied`, `duplicate`, `stale`; a write the store's guard
   turned into a no-op (a lost race) is `stale`, never `applied`. A site is compared byte for byte: `WH1`, `wh1` and
   `WH1 ` are three sites.
3. **The consumer** (`inbound/kafka.WorkRuleConsumer`) is the shape of the qualification consumer
   ([ADR 0047](./0047-associate-qualifications-as-a-local-copy.md) decision 3) on the same topic and a group of its own:
   topic wait ([ADR 0045](./0045-group-consumers-wait-for-their-topics-before-joining.md)), earliest offset on a new
   group, commit after handling, only `cmd/workforce` runs it, on the group it exposes as `Group()`. It acts on the full
   type `com.warehouse.wms.workforce-scheduling.workrulepolicy.WorkRulePolicyChanged` and commits past every other type
   of the topic, the qualification events included (the qualification consumer commits past this one in turn).
   **Poison**, parked at once in `<topic>.dlq` with error headers, counted as `poison` and committed past: a message that
   is not a valid CloudEvent; whose `dataschema` is not
   `urn:warehouse:workforce-scheduling:events:WorkRulePolicyChanged:v1`; whose `subject` is not the site; a site that is
   not 1-64 bytes of valid UTF-8 without a control character or U+FFFD; a `version` outside 1..2147483647; **a
   `max_shift_minutes` outside 60..960**; or a write the store refuses because of the data (SQLSTATE class 22 or 23).
   **A database blip is not poison**: any other failure of the apply is retried with a jittered backoff from 500 ms to a
   30 s cap for as long as the consumer lives, nothing is dead-lettered and the offset stays uncommitted. Replaying a
   dead letter is safe and idempotent, as in ADR 0047.
4. **It is off by default.** `WORK_RULE_CONSUMER_GROUP` is OPTIONAL and its own variable: the qualification consumer's
   group would pair two kinds of handler on one group's partitions and drop messages. Unset means no consumer and an
   empty copy, so the environment variable decides alone, as before. The chart renders it empty (`workRule.consumerGroup`,
   suggested `workforce-management-work-rules`), into the api Deployment only.
5. **The cap is resolved per use, from the site, and the policy is authoritative.** `WorkRuleCap.Hours(site, fallback)`:
   - an associate's site is its roster `siteCode` ([ADR 0034](./0034-site-scoped-staffing-gap.md)); the site of a plan
     is its plan key (`siteCode`, alias `buildingId`, [ADR 0035](./0035-sitecode-converges-building-id.md));
   - when the copy holds a policy for that site the cap is `max_shift_minutes / 60` hours, **including when it is larger
     than `MAX_HOURS_PER_SHIFT`**; otherwise it is `MAX_HOURS_PER_SHIFT`, exactly as configured;
   - an associate with no `siteCode` always uses the fallback and the copy is not even read; a plan key that names no
     policy (a legacy `bldg-1`) uses the fallback;
   - a stored value outside 60..960 is never applied (it cannot be stored by the consumer or by the CHECK; this is the
     last line): the fallback is used;
   - a failed read of the copy is an error, never the fallback: the cap is a limit, and answering a failed read with
     another limit would be a silent decision.
6. **Behaviour change, recorded.** Until this record the environment variable was the only limit, so no site could log
   more than 8 hours (by default) in one closed interval or plan more than 8 hours per head. Once a site has a policy
   larger than the fallback, that site can: the policy is the owner's statement of the site's rule and the whole point of
   moving the source. The bound is the owner's own: `max_shift_minutes` is 60..960 (the 16 hour ceiling of its shift
   calendar), so the cap can never exceed 16 hours and never fall under 1 hour; anything else is poison, never applied.
   A tighter policy (below the fallback) tightens the cap in the same way. Nothing is judged retroactively: hours already
   logged stay as they are, a policy that arrives while a shift is running changes the cap of the next closed interval.
   The fallback is not a floor and not a ceiling over the policy.
7. **Units.** The policy is in minutes and the use cases compare hours as `float64`: `minutes / 60`. 600 minutes is
   10 hours, 90 minutes 1.5. A test pins the unit through the use cases, and a property test pins that the resolved cap
   is the policy's value, never below 1 hour, for every stored value and every fallback.
8. **The environment variable is demoted, not deleted.** `MAX_HOURS_PER_SHIFT` (chart `config.maxHoursPerShift`) is read
   by the same three binaries with the same default and the same exit on a non-number, and is documented as the
   fallback in the configuration reference and the chart. It cannot go: an associate with no `siteCode` (a legacy roster
   row, [ADR 0034](./0034-site-scoped-staffing-gap.md)) has no site to ask.
9. **Observability** ([ADR 0048](./0048-fleet-observability-standard-v2.md)). Flat counters, which the Prometheus
   exporter keeps as they are when they end in `_total`: `work_rule_policy_messages_total{outcome}` (applied, duplicate,
   stale, poison, retried), `work_rule_cap_total{source}` (`policy`, `fallback`: one count per resolution, so "fallback
   only" is measurable before anything is demoted) and the gauge `work_rule_policy_last_applied_unixtime` (absent until
   a message changed the copy). The only attribute keys are the two closed sets above: no site, no associate, no event
   text, and no database text in a log or a span (the consumer logs the event id, the outcome, the version, and an error
   described by kind or SQLSTATE, with line breaks stripped).
10. **The consumed contract is pinned.** workforce-scheduling's `apis/asyncapi.yaml` is the byte copy already pinned in
    `internal/adapters/inbound/kafka/testdata/workforce-scheduling.asyncapi.yaml` (`contracts/pinned.json`); it is
    the copy of that repository's `develop` at `2630196` (which carries the flex-offer events `FlexOfferOpened`,
    `FlexOfferAccepted` and `FlexOfferClosed` on the same topic; this change acts on none of them), so this change
    needs no pin refresh. The consumer contract tests run the producer's own examples (`defined`, `changed`) through the real
    consumer, check the channel address, the type and dataschema constants, the limits (`60..960`, site 1..64, version
    >= 1) and the required `data` fields against the producer's schema, and a guard fails when a message is on the topic
    and is neither consumed nor named as ignored by this consumer. `apis/asyncapi.yaml` declares `WorkRulePolicyChanged`
    as consumed on the existing channel.

## Consequences

- With `WORK_RULE_CONSUMER_GROUP` unset, or no policy for a site, nothing changes: the same cap, the same refusals, one
  extra indexed read per closed interval or plan commit (none for an associate with no site).
- A site whose policy is larger than the fallback accepts what it refused before; a site whose policy is smaller refuses
  what it accepted before. Both follow from the owner's rule and are visible as `work_rule_cap_total{source="policy"}`.
- A persistent, unclassified database failure holds the consumer's partition and freezes the copy; the same failure
  makes the three use cases answer an error rather than a guess. `work_rule_policy_messages_total{outcome="retried"}`
  rising and a frozen `work_rule_policy_last_applied_unixtime` are how it shows.
- A dead letter whose topic does not exist yet stops the consumer once and the pod restarts, like the other consumers.
- `site_work_rule_policy` holds one number per site, no personal data; `work_rule_consumed_events` grows by one row per
  applied or stale message and has no retention yet, like `qualification_consumed_events`.
- A plan committed under the plan key of a site judges by that site's policy; a plan key that is not a site code keeps the
  fallback.

## Release checklist and carries

No release-checklist file exists in this repository, so the rows live here (they are the changes a release of this
record needs and what is left for later).

| Row | Where | State |
|---|---|---|
| Create `warehouse.workforce-scheduling.events` and `warehouse.workforce-scheduling.events.dlq` (shared with ADR 0047) | platform / warehouse-infra | before `WORK_RULE_CONSUMER_GROUP` is set |
| Register the consumer group `workforce-management-work-rules` (a group of its own, next to the qualification group) for workforce-management, and set `workRule.consumerGroup` in the target environment's chart values | warehouse-infra, deployment values | empty keeps the consumer off |
| Apply migration 000010 (runs with the existing migration job) | release | unshipped until released, edited in place until then |
| **Cutover:** the policy must be present before the demotion matters. Publish a policy for every site that has one in workforce-scheduling, switch the consumer on, and read `work_rule_cap_total{source="policy"}` per site before saying that the environment variable is "only a fallback" in any runbook; until the group is set and the events have been consumed, `MAX_HOURS_PER_SHIFT` is still the only limit that runs | operations | after the topic and the group exist |
| Build `system/<version>/` after the release | `system-assets-release` | the overlay entry is already in the repository |
| **Carry:** refuse to boot when neither source exists (no group, no `MAX_HOURS_PER_SHIFT`); not done, the variable has a default | a later change | optional |
| **Carry:** workforce-scheduling deletes the `x-no-consumer-reason` of `WorkRulePolicyChanged` now that this consumer exists, and the sibling repositories that pin its spec refresh the byte copy | workforce-scheduling and its consumers | after this change is on `develop` |

## Related

- [ADR 0047](./0047-associate-qualifications-as-a-local-copy.md): the consumer shape this one mirrors, and the other
  consumer of the topic.
- [ADR 0045](./0045-group-consumers-wait-for-their-topics-before-joining.md) and
  [ADR 0043](./0043-propose-heads-from-the-published-labour-plan.md): the topic wait and the labour-plan consumer.
- [ADR 0034](./0034-site-scoped-staffing-gap.md) and [ADR 0035](./0035-sitecode-converges-building-id.md): the associate's
  `siteCode` and the plan key.
- [ADR 0048](./0048-fleet-observability-standard-v2.md): no associate id, no database text.
- workforce-scheduling's ADR 0004 (the work-rule source) and ADR 0012 (the policy, its limits and its event).
