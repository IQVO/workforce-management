---
id: 0049-head-counts-per-process-path
slug: /adr/0049-head-counts-per-process-path
title: 0049. Head counts per process path and labour move recommendations
sidebar_label: 49. Head counts per process path
sidebar_position: 50
description: "ADR 0049: an optional sampler publishes PathHeadcountSampled per (site, path) on warehouse.workforce.events: working and on-break heads as counts, never an associate id, with a per-key version. Off until PATH_HEADCOUNT_INTERVAL is set."
---

# 49. Head counts per process path and labour move recommendations

## Status

Accepted (2026-12-26). It extends [ADR 0046](./0046-attendance-events-on-the-integration-topic.md) (one more type on the
integration topic). Decision 2 (below) amends [ADR 0002](./0002-stop-at-the-path-boundary.md): the context may
recommend a move of a number of heads. It still links no person to a task and performs no move.

## Context

warehouse-planning is to project, per site and process path, whether the backlog will be done before its cutoffs. It
needs how many people are on each path now. No integration event says it: the attendance events carry no path, and
`LaborAssigned`, `LaborReassigned` and the breaks are analytics-topic only. This context holds the assignments, so it
must publish the number.

## Decision

1. **A sampler publishes `PathHeadcountSampled`**, type
   `com.warehouse.wes.workforce-management.assignment.PathHeadcountSampled`, on `warehouse.workforce.events` through the
   outbox, one message per (site, path). Key and `subject` are `<siteCode>/<pathId>`. `data` is
   `{site_code, path_id, working_heads, on_break_heads, observed_at, version}`.
2. **Counts only.** The fact never carries an associate id, a name or money.
3. **What is counted:** active assignments of not-ended shifts with a known site. `working_heads` excludes people on a
   break, `on_break_heads` counts exactly those. `path_id` is the canonical join form (trimmed, upper case); stored ids
   that differ only in that are summed.
4. **A snapshot, not a delta.** A consumer keeps the greatest `version` per (site, path) and replaces its copy. A path
   that had people at its last sample and has none now is published once with both counts 0.
5. **Off by default.** `PATH_HEADCOUNT_INTERVAL` defaults to `0`; only `cmd/workforce` runs the sampler. Passes are
   serialised with a Postgres advisory lock, so versions grow in observation order.
6. **Integration topic only.** The analytics topic does not carry it: the analytics product derives heads from the
   assignment events it already has.

## Consequences

- Migration 000008 adds `path_headcount_version` (last sample and version per key).
- With `N` API replicas each one samples on its own timer: up to `N` messages per key per interval. They are full
  snapshots with growing versions, so a consumer's result does not change; outbox retention bounds the table.
- A count of 1 can point to a person for someone who already sees the roster. The message itself carries no identity.
- A consumer must treat a silent key as stale, not as empty: the sampler may be off or down.
- Paths are matched by exact canonical id in this version; a consumer that uses other ids sees no head count.

## Alternatives rejected

- **Publish `LaborAssigned` and breaks on the integration topic.** It puts associate ids on a topic other contexts read
  and makes each of them rebuild the roster.
- **A REST read on this context.** Fleet rules forbid a synchronous call for this; consumers keep a local copy.

## Decision 2: labour move recommendations

warehouse-planning (its ADR 0031) publishes `PathProjectionUpdated` per (site, path): state, working and required
heads, backlog and the earliest at-risk cutoff. This context keeps the greatest `version` of each and proposes moves.
`CutoffAtRisk` and `CutoffRiskCleared` are ignored: the projection carries the same state.

- **Off by default.** `MOVE_RECOMMENDATIONS_ENABLED` defaults to `false`: the type is ignored, the list is empty and
  there is nothing to decide. The type is read by the existing labour-plan consumer and group.
- **Shift.** The paths are those of the site's most recently committed shift plan; a path not in it is neither donor
  nor receiver. Plans committed before migration 000009 have no commit time and are never current.
- **Rule**, run for the site in the same transaction that stores a newer projection:
  - receivers are `AT_RISK` paths, earliest cutoff first, then path id; `need = required - working`;
  - donors are `OK` paths, largest spare first; `spare = working - max(required, floor)`, `floor = 1` when the path has
    backlog. `working` is the lower of the projection and what this context sees working now;
  - `eligible` = people now working the donor, not on break, whose qualifications allow the receiver (the same check
    as the `AssignLabor` gate);
  - `heads = min(need, spare, eligible)`, proposed when at least 1;
  - a projection older than 10 minutes, or without both head counts, is not used.
- **Lifecycle.** `PROPOSED`, `ACCEPTED`, `DISMISSED`, `EXPIRED`. A recommendation expires after 10 minutes, or when a
  newer projection no longer supports it (need, spare, eligible people or cutoff). While one is unexpired, the same
  (from, to) pair is not proposed again; accepted heads stay reserved on both paths.
- **Accepting records the decision and moves nobody.** The supervisor then makes the assignments; the
  `AssignLabor` gate remains the authority on qualifications.
- **Routes:** `GET /sites/{siteCode}/shifts/{shiftId}/move-recommendations` and
  `POST .../{id}/acceptances` / `.../{id}/dismissals`.
- **Event:** `com.warehouse.wes.workforce-management.moverecommendation.LabourMoveRecommended` on
  `warehouse.workforce.events` through the outbox, key and `subject` `<siteCode>/<shiftId>`: `recommendation_id,
  site_code, shift_id, from_path_id, to_path_id, heads, cutoff_at, expires_at`. Heads and counts only.
- **Authority:** recommend only (L2 in ADR 0041 terms). No MCP tool or A2A skill.

### Consequences of decision 2

- It needs `PATH_HEADCOUNT_INTERVAL` here and warehouse-planning's shift projection to be on.
- After an accepted move, the reservation and the donor's new head count can both apply until the recommendation
  expires, so a second proposal may be smaller than it could be.
- `eligible` is a count per pair: the same qualified person can back a proposal to two receivers.
- A plan committed ahead for the next shift becomes the current one as soon as it is committed.
- A count of 1 can point to a person for someone who already sees the roster; no id is carried.
