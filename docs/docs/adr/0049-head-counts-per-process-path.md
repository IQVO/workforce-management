---
id: 0049-head-counts-per-process-path
slug: /adr/0049-head-counts-per-process-path
title: 0049. Head counts per process path
sidebar_label: 49. Head counts per process path
sidebar_position: 50
description: "ADR 0049: an optional sampler publishes PathHeadcountSampled per (site, path) on warehouse.workforce.events: working and on-break heads as counts, never an associate id, with a per-key version. Off until PATH_HEADCOUNT_INTERVAL is set."
---

# 49. Head counts per process path

## Status

Accepted (2026-12-26). It extends [ADR 0046](./0046-attendance-events-on-the-integration-topic.md) (one more type on the
integration topic) and keeps [ADR 0002](./0002-stop-at-the-path-boundary.md) as it is: nothing here links a person to a
task, recommends a move or performs one.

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
