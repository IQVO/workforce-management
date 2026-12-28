# Project: Workforce Management (Supporting Bounded Context)

<!-- harness-template: v4 -->

Owns "who is on shift, on which process path, at what rate; direct vs
indirect hours." Covers the **shift-start planning horizon** (a human commits
a headcount split across paths) plus **intra-shift assignment tracking**
(moving people between paths as backlogs deviate — the move itself is a human
call; this context makes the gap legible and, with
`MOVE_RECOMMENDATIONS_ENABLED=true` (default off, ADR 0049), recommends moves a
supervisor accepts or dismisses; it does not decide). It stops at
the **path boundary**: it never links an associate to a specific task —
individual task dispatch belongs to `fulfillment-execution`. Docs:
<https://iqvo.github.io/workforce-management/> and [`docs/`](docs/).

Source of truth for the domain model: `/Users/claudioed/docs/fulfillment-reference-ddd.md`
and `/Users/claudioed/warehouse-systems-ddd.md`. Honor that ubiquitous language.

## Hard rules (read before writing any code)

1. **Architecture is NON-NEGOTIABLE: hexagonal / Ports & Adapters.**
   Domain depends on nothing; application depends on domain; adapters depend
   on application/domain. No framework or SQL types in the domain layer.
   Enforced by an arch-go fitness test (ADR-0007, `make arch-test`).
   Layer map: `.claude/rules/architecture-and-testing.md`.
2. **Never link an associate to a specific task** (ADR-0002): the context
   stops at the path boundary; task dispatch is `fulfillment-execution`'s.
3. **Events: CloudEvents 1.0 is MANDATORY** for every Kafka message produced
   or consumed (integration `warehouse.<ctx>.events` AND analytics
   `warehouse.<ctx>.analytics`), structured content mode, ADR-0026:
   - No flat envelope, no dual-write, no dual-read, no envelope toggle env var.
   - Build/decode ONLY via `internal/adapters/kafka/cloudevents/` (sdk-go v2
     `event`); transport stays kafka-go.
   - Consumers dispatch on the FULL `type`, ignore unknown types, dedupe on
     `id`, and DLQ/skip (never crash, never parse a legacy shape) anything that
     fails CloudEvents validation.
   - Breaking payload change => new `.v2` type + new dataschema version,
     never mutate.
   - Required attributes, type naming, this service's types:
     `.claude/rules/cloudevents-envelope.md`.
4. **Errors are RFC 7807** `application/problem+json`, mapped from typed domain
   errors in the http adapter (ADR-0005) — never a bespoke error shape.
5. **JSON DTOs live in the http adapter; never leak domain structs directly.**
6. **The four invariants** each need a dedicated failing-path test at domain
   + use-case + HTTP layers: `plannedHeads > installedStations` rejected on
   `ShiftPlan` commit; double-booking (second ACTIVE assignment for the same
   associate) rejected; assignment without required certification rejected
   (the gate accepts the legacy certification list OR the local copy of
   workforce-scheduling's qualifications, byte-exact names; ADR-0047; the copy
   is fed by the optional consumer `QUALIFICATION_CONSUMER_GROUP`, and the
   certify route and the `certifications` field are deprecated);
   assignment while on an active break rejected.

## Key commands

```bash
make check-fast   # fmt-check + vet + arch-test + tests of changed packages — before saying "done"
make check        # fmt-check, vet, build, lint, test (-race), ~1 min, no DB needed
make check-all    # check + coverage gate (90%) + arch-test + bdd — before pushing
make vuln         # govulncheck — run after touching go.mod/go.sum

docker compose up -d && go run ./cmd/workforce   # :8080, applies migrations on boot
# needs DATABASE_URL and KAFKA_BROKERS (the process-path catalogue is replayed from Kafka; PATH_CATALOGUE_FILE is gone, see README.md env table)
```

`make help` lists every target; each mirrors a `.github/workflows/ci.yml` job.
`lefthook install` wires `make check`/lint into git hooks (optional; hooks are
per-clone, so run `make check` proactively). Mutation, integration, BDD, coverage
details: `.claude/rules/architecture-and-testing.md`.

## Definition of Done

- `go build ./...`, `go vet ./...`, `go test ./...` (and `-race`) all green;
  gofmt clean; every package has a doc comment.
- README.md updated (run steps, endpoints w/ curl, layering note).
- If `apis/openapi.yaml` changed, run `cd docs && npm run gen-api-docs` and
  commit the result (CI's `docs-api-drift` job fails on any diff); update
  `apis/asyncapi.yaml` and `docs/docs/ecosystem/integration.md` together.
  Details: `.claude/rules/docs-and-api-drift.md`.

## Reference rules (path-scoped; OpenCode/Codex must read them manually)

- `.claude/rules/domain-model.md` — ubiquitous language, aggregates &
  invariants, domain events, use cases, REST API surface.
- `.claude/rules/integrations.md` — outbound clients, process-path
  catalogue, consumed topics, outbox, CORS.
- `.claude/rules/analytics-and-observability.md` — analytics data product
  (ADR-0010), MCP adapter (ADR-0008), OTel.
- `.claude/rules/frontend.md` — the `web/` micro-frontend remote.

Fleet-wide rules: `.claude/rules/fleet/*.md` (canonical in IQVO/warehouse-docs `agents/fleet/`; never hand-edit).

Harness: `HARNESS.md` (what each CI job and local gate runs, and why) and `INCIDENTS.md` (the fleet incident log: every escaped failure and the guard that now catches it).

A2A: `cmd/a2a` (port 8093) is this context's read and write Agent2Agent agent, skills `staffing_status` (read), `assign_labor` (write), decided in `docs/docs/adr/0039-a2a-inbound-adapter.md`; delegation only (facts stay CloudEvents on Kafka), unauthenticated like REST and MCP; rules in `.claude/rules/fleet/a2a.md`. Every MCP tool and A2A skill declares an authority level (MCP `com.warehouse/authority`, A2A tag `authority:L<n>`; ADR-0041, `TestEveryAgentToolDeclaresAuthority`); `assign_labor` is L3 and takes optional `proposalId`, `approvedBy`, `agentId`, which the adapter records as `initiated_by` on `LaborAssigned`/`LaborReassigned` (REST writes carry none).

<!-- harness:system-assets:start (generated by tools/migrate_v4.py in warehouse-harness-template; do not hand-edit) -->
## System assets: every contract change produces a new asset

A change to a REST API, an event (channel, type, payload), an MCP tool, an A2A skill, or a call this context makes or an event it consumes is only done when the release that carries it has its folder `system/<version>/` on develop. Order: merge the change, release, deploy, then build the folder with the `system-assets-release` skill and PR it. Update `system/interactions.overlay.yaml` in the SAME PR as the integration change. The fleet `harness-health` report flags a release without its folder.
<!-- harness:system-assets:end -->

<!-- harness:scoped-rules:start (generated by tools/migrate_v3.py in warehouse-harness-template; do not hand-edit) -->
## Scoped rules and harness

Claude Code loads each rule below automatically when you touch the matching paths. OpenCode and Codex do NOT: read the rule BEFORE editing matching files.

| When touching | Read |
|---|---|
| `internal/adapters/outbound/analyticsstore/**`, `internal/**/analytics*/**` | `.claude/rules/analytics-and-observability.md` |
| `cmd/**`, `internal/**`, `migrations/**` ... | `.claude/rules/architecture-and-testing.md` |
| `internal/adapters/**`, `internal/domain/shared/**`, `apis/asyncapi*` ... | `.claude/rules/cloudevents-envelope.md` |
| `docs/**`, `apis/**`, `README.md` | `.claude/rules/docs-and-api-drift.md` |
| `internal/**`, `cmd/**`, `features/**` ... | `.claude/rules/domain-model.md` |
| `web/**` | `.claude/rules/frontend.md` |
| `internal/adapters/**/kafka/**`, `internal/adapters/outbound/events/**`, `apis/asyncapi*` ... | `.claude/rules/integrations.md` |

Hooks (`scripts/harness/hook.py`, wired for Claude Code, Codex and OpenCode) block pushes to develop/main, `--no-verify`, bare `rm -rf`, and edits to generated files, and feed gofmt/vet findings back after each edit. Before saying "done" run `make check-fast`; the full gate is `make check-all`. `HARNESS_OFF=1` disables the hooks when debugging the harness itself.
<!-- harness:scoped-rules:end -->
