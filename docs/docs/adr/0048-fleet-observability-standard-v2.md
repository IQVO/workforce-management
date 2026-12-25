---
id: 0048-fleet-observability-standard-v2
title: "0048. Fleet observability standard v2"
sidebar_label: "0048. Observability standard v2"
---

# 0048. Fleet observability standard v2

Date: 2026-12-25

## Status

Accepted. Extends [ADR 0015](0015-standard-metrics-convention.md).

## Context

The service already exported traces and metrics, but left gaps: probe requests
on `/readyz` were traced, outbound HTTP calls and some consumers had no span,
and associate ids reached logs and spans (raw request paths, the qualification
warnings, decode and database error texts that quote the payload). The data is
employee data.

## Decision

- One HTTP chain (`internal/adapters/httpobs`) for REST, reports, MCP and A2A:
  probes excluded; the request log carries the route pattern only; the span is
  given the route pattern instead of the path and query.
- Outbound HTTP clients use `otelhttp`; the OLTP pool reports `otelpgx` stats.
- One producer span per published message (outbox relay, direct publishers,
  dead-letter writes) and a consumer span in every consumer. The replay caches
  trace only live messages and failures.
- One span per `tools/call`, including calls the SDK refuses; MCP tool and A2A
  skill names are bounded to the known set and no argument text is recorded.
- `internal/adapters/decodeerr` describes decode, envelope and database
  failures by kind, field, offset or SQLSTATE before they reach logs, spans or
  the `x-dlq-error` header.
- No associate id in logs or spans. The qualification warnings of
  [ADR 0047](0047-associate-qualifications-as-a-local-copy.md) no longer carry
  `associate_id`; `trace_id` and the event id remain.

## Consequences

- To find the associate behind a warning, start from the event id or the trace
  and read the data store.
- The dead-letter message still carries the original payload; only the
  `x-dlq-error` header changed.
- The business counter keeps its name `workforce.labor_assignments`, because
  dashboards read it.
