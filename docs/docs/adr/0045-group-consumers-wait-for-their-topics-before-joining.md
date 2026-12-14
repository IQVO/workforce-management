---
id: 0045-group-consumers-wait-for-their-topics-before-joining
slug: /adr/0045-group-consumers-wait-for-their-topics-before-joining
title: 0045. Group consumers wait for their topic before joining their group
sidebar_label: 45. Consumers wait for their topic
sidebar_position: 46
description: "ADR 0045: kafka-go joins the consumer group inside NewReader; a topic missing at that moment gets an empty assignment and is never picked up. The analytics consumer and the labour-plan consumer now poll topic metadata until their topic exists, then build their reader: no upper bound, clean cancel, never creates a topic, /readyz unchanged. The two replay caches are not sites: they cannot reach NewReader before their topic exists."
---

# 45. Group consumers wait for their topic before joining their group

## Status

Accepted (2026-12-13). Narrows nothing and changes no contract: the topics, the
groups, the CloudEvents envelope ([ADR 0026](./0026-cloudevents-mandatory-event-envelope.md)),
the DLQ ([ADR 0022](./0022-resilience-circuit-breakers-retry-dlq-shutdown.md)) and
the environment contract are as they were. It refines
[ADR 0038](./0038-postgres-and-kafka-are-the-only-runtime.md) (readiness checks
the broker, not the topics), which stays true. No earlier ADR in this repository
recorded the limit below, so there is no status note on an older record.

## Context

Two consumers in `internal/adapters/inbound/kafka` join a stable, shared group
and commit after handling:

| Consumer | Binary | Topic | Group | Topic is created by |
|---|---|---|---|---|
| `AnalyticsConsumer` | `cmd/workforce-projector` | `warehouse.workforce.analytics` | `ANALYTICS_CONSUMER_GROUP` | the first write of `cmd/workforce`'s outbox relay |
| `LabourPlanConsumer` ([ADR 0043](./0043-propose-heads-from-the-published-labour-plan.md)) | `cmd/workforce` | `warehouse.warehouse-planning.events` | `LABOUR_PLAN_CONSUMER_GROUP` | the first event warehouse-planning publishes |

Fleet convention: the producing writer creates its topic, this service never
does. On a fresh cluster with `auto.create.topics.enable=false` either consumer
can therefore start before its topic exists.

Verified for this decision on kafka-go v0.4.51 and
`confluentinc/confluent-local:7.6.1` with `auto.create.topics.enable=false`:

- `kafkago.NewReader` starts the consumer group join at **construction**, not at
  the first fetch.
- kafka-go's group leader tolerates a missing topic and returns a generation
  with **empty assignments**.
- `WatchPartitionChanges` is off by default (and on these readers), so nothing
  triggers a rebalance when the topic later appears: the heartbeat keeps the
  empty generation alive and the consumer stays silent until the process
  restarts. The projection never moves, or the labour-plan copy never fills,
  although the topic fills up.

The red-first test, `TestConsumersPickUpTopicsCreatedAfterStart`
(`internal/adapters/inbound/kafka/topic_wait_integration_test.go`), reproduces it
on unmodified `develop`: both consumers start before their topics exist, the
topics are created and one valid event published to each 3 s later, and neither
consumer picks it up:

```text
the analytics consumer picked the topic up after it appeared: not reached within 60s
the labour plan consumer picked the topic up after it appeared: not reached within 60s
```

Two near-misses hide the defect on other setups:

- On a broker with `auto.create.topics.enable=true` the consumer's own
  offset/metadata round trips create the topic, so the missing-topic window never
  exists.
- On a fresh cluster the FIRST group join fails for several seconds with
  `Group Coordinator Not Available` while the internal offsets topic
  bootstraps; a topic appearing inside that window beats the first successful
  join. The test therefore bootstraps the group coordinator with a throwaway
  group first.

### Which `NewReader` sites are sites

| Site | Joins a group? | Decision |
|---|---|---|
| `analytics_consumer.go` `NewAnalyticsConsumer` | yes, shared group | wait + lazy reader |
| `labour_plan_consumer.go` `NewLabourPlanConsumer` | yes, shared group | wait + lazy reader |
| `kafkacatalog/consumer.go` `NewConsumerForTopic` | yes, process-unique group | **not a site**, see below |
| `laborperformancecache/consumer.go` `NewConsumerForTopic` | yes, process-unique group | **not a site**, see below |

(`segmentio` is the import alias of kafka-go in the two inbound files, so a plain
search for `kafkago.NewReader` finds only the two replay caches.)

The two replay caches (process-path catalogue, labor-performance measured-rate
cache) are not sites: before they call `NewReader` they call `newTargetOffsets`,
which reads the topic's partitions and returns the broker's
`Unknown Topic Or Partition` for a topic that does not exist. Construction then
fails **closed** with no reader and therefore no group join, the composition
root's boot retry ([ADR 0032](./0032-bootretry-first-outbound-dial.md)) tries
again, and a pod whose topic is still missing after the retry budget exits and
is restarted: the opposite of a silent consumer. This is pinned by
`TestNewConsumerForTopic_MissingTopicFailsBeforeAnyGroupJoin` in both packages
(green on `develop`, broker without auto-creation; the same call succeeds once
the topic exists). Putting a wait there would turn a deliberate fail-closed boot
into an open-ended one, so it is left alone.

There are no other service consumers. The other `NewReader` calls are test
helpers: group-less partition or `ReadMessage` readers
(`cmd/workforce/e2e_integration_test.go`, `outbox_trace_integration_test.go`,
the DLQ read in `analytics_shutdown_integration_test.go`) and two throwaway
readers with a `GroupID` that only verify what a test just published
(`publisher_partition_integration_test.go`, the DLQ read in
`analytics_dlq_integration_test.go`). Test helpers are not sites and are left as
they are.

## Decision

1. `AnalyticsConsumer.Run` and `LabourPlanConsumer.Run` wait before the group
   joins: a `topicWait` polls the broker metadata (`kafkago.Client.Metadata` with
   the explicit topic) until the topic exists with a leader.
2. The reader is built **after** the wait (`lazyReader`), once, from the same
   configuration as before (`StartOffset: FirstOffset`, so a fresh group replays
   the whole history). The constructors no longer call `kafkago.NewReader`. A
   reader injected on the struct (unit tests) is used as-is. `Close` before
   `Run`, or during the wait, releases no reader and returns nil.
3. Wait semantics: capped exponential backoff (250 ms doubling to 5 s), **no
   upper bound**, one INFO log per ~10 s naming the missing topic, and a
   cancelled context ends the wait; `Run` then returns `nil` like every other
   clean stop of these consumers. A probe error (broker down at boot) is retried
   exactly like a missing topic.
4. Topics stay **out of `/readyz`**: readiness is still the drain gate, a
   Postgres ping and a Kafka broker check ([ADR 0038](./0038-postgres-and-kafka-are-the-only-runtime.md)).
   The wait lives in the consumer startup path only.
5. The probe never creates a topic. Each poll uses a FRESH `kafkago.Transport` (a
   shared transport serves metadata from its cached cluster layout and keeps
   answering "does not exist" after the topic appeared); the transport's cache is
   populated only by its own all-topics discovery request, so the probe observes
   the cluster without creating anything.
6. No new environment variable, no chart change, no contract change.

## Consequences

- A fresh cluster converges on its own: the first event creates the topic, the
  wait ends, the group joins from the earliest offset and the consumer catches up.
  No pod restart.
- A Kafka outage at boot no longer ends these consumers with dial errors: the
  wait retries (logging at most every ~10 s) while `/readyz` reports the broker
  down. A broker going away AFTER a successful boot is unchanged: the reader's
  error still returns from `Run`.
- The same gap exists on every other kafka-go group consumer in the fleet; each
  repository carries its own local copy of this wait (no shared module).

## Out of scope

- Any `/readyz` change (rejected: ADR 0038).
- kafka-go's `WatchPartitionChanges` as the alternative: it triggers rebalances
  for every partition event, a broader behavioural change than waiting once at
  startup, and it was not verified against this defect.
- Topic creation by the service.
- The two replay caches (see "Which `NewReader` sites are sites").
