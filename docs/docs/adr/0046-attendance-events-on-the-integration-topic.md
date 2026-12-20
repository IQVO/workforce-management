---
id: 0046-attendance-events-on-the-integration-topic
slug: /adr/0046-attendance-events-on-the-integration-topic
title: 0046. AssociateShiftStarted and AssociateShiftEnded on the integration topic
sidebar_label: 46. Attendance events on the integration topic
sidebar_position: 47
description: "ADR 0046: the two attendance events join ShiftPlanCommitted on warehouse.workforce.events, additive, one message each keyed by the associate id, with an optional site_code (omitted when the site is unknown). A planned workforce-scheduling context compares them with its published schedule. No shift key is added: a roster entry has none."
---

# 46. AssociateShiftStarted and AssociateShiftEnded on the integration topic

## Status

Accepted (2026-12-19). Additive: no existing type, field or topic changes. It amends the statement in
[ADR 0010](./0010-analytical-data-product.md), [ADR 0016](./0016-transactional-outbox.md) and the AsyncAPI
header that the integration topic carries only `ShiftPlanCommitted`; those records are not edited.

## Context

The fleet is adding a `workforce-scheduling` context (WMS tier, repository `IQVO/workforce-scheduling`, its ADR
0001) that owns who is scheduled on which dated shift. To judge adherence it must compare the schedule with when
an associate actually started and ended a shift. Those facts exist here as `AssociateShiftStarted` and
`AssociateShiftEnded`, but only on the internal analytics topic, which a sibling may not read (the analytics topic
is this service's own data product, [ADR 0010](./0010-analytical-data-product.md)).

They are also too thin to use. Their payload is the associate id only, and the domain events carry no site. The
roster entry (`AssociateShift`) has a `siteCode` since [ADR 0034](./0034-site-scoped-staffing-gap.md), empty for a
legacy row, and no shift id at all: a roster entry is "this associate is working now", not "this associate is
working shift S1".

## Decision

1. `AssociateShiftStarted` and `AssociateShiftEnded` are also published on `warehouse.workforce.events`, one
   message per occurrence, through the same transactional outbox and the same `Publisher.Encode` as
   `ShiftPlanCommitted` ([ADR 0016](./0016-transactional-outbox.md)). Same `type` as on the analytics topic;
   `dataschema` `urn:warehouse:workforce-management:events:<EventName>:v1`.
2. Kafka key and CloudEvents `subject` are the associate id, as on the analytics topic.
3. `data` is `{associate_id, site_code?}`. `site_code` is the roster entry's canonical site and is OMITTED when
   unknown. A consumer must read absence as "unknown", never as a site and never as "all sites". The
   certifications held at shift start are not carried: they are not an attendance fact.
4. The two domain events gain a `SiteCode` field, set by the `AssociateShift` aggregate from its own site
   (`AtSite`). The existing constructors keep their signatures and leave it empty.
5. The analytics payloads are unchanged. They gain nothing from this decision.
6. No shift key is added. The new context matches an attendance message to its own shift window by site,
   associate and `time`. When `scheduled_shift_id` exists in this service
   (workforce-scheduling ADR 0002) it joins the payload as another additive optional field in its own ADR.

## Consequences

- The integration topic now carries three types (`ShiftPlanCommitted` plus the two). Consumers already dispatch
  on the full `type` and ignore unknown ones, so `wes-work-planning` and `warehouse-planning` are unaffected.
- One more outbox row per shift start and per shift end, on top of the analytics row. Row order within one
  `Publish` is the integration message first, then the analytics one.
- Tests that selected an outbox row by event type alone now see two rows for these two events (one per topic) and
  select by topic and type.
- Retiring an associate-level field or a `site_code` later is a breaking change with its own ADR; this one only
  adds.
- A roster entry ended and started again for the same associate raises a new pair; the consumer pairs a start
  with the next end for the same associate and site.
