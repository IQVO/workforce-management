// Package kafka provides the inbound Kafka adapter for the workforce analytics
// data product: a consumer that reads the analytics topic and applies each
// event to the Labor Utilization & Staffing projection, exactly once per
// CloudEvents id despite Kafka's at-least-once delivery. Every message is a
// CloudEvents 1.0 structured-mode event (ADR-0026); one that fails
// CloudEvents validation (including the retired flat envelope) is a
// deterministic poison message and goes straight to the DLQ.
//
// ADR-0022 (ported from order-management's ADR-0025) adds bounded
// in-process retry plus a dead-letter topic to this consumer: a
// genuinely poisoned event (one whose projection application keeps
// failing) is retried up to maxAnalyticsHandlerAttempts times with
// jittered backoff, then published raw to <topic>.dlq (analyticsDLQTopicSuffix)
// and its offset committed anyway — one poison message must never block
// every other event behind it on this partition.
//
// Run's retry loop deliberately does NOT simply call HandleMessage
// (CloudEvents decode + MarkProcessed + apply, all in one) in a loop:
// ProcessedEvents.MarkProcessed is a one-shot "insert if absent" gate,
// not itself transactional with the projection Apply call that
// follows it, so calling MarkProcessed again on a retry of the SAME
// CloudEvents id would report isNew=false (already seen) and silently skip
// re-applying — turning a genuine transient projection failure into a
// falsely-successful no-op that never reaches the DLQ. Run's retry
// therefore marks-processed AT MOST ONCE per fetched message
// (retried on its OWN, since MarkProcessed can itself hit a transient
// infra error) and retries ONLY the apply step afterwards — see
// handleFetchedMessage below.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/cenkalti/backoff/v4"
	segmentio "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/claudioed/workforce-management/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/workforce-management/internal/analytics/report"
	"github.com/claudioed/workforce-management/internal/application/ports"

	"github.com/claudioed/workforce-management/internal/adapters/decodeerr"
)

// tracerName identifies this adapter's instrumentation scope.
const tracerName = "github.com/claudioed/workforce-management/internal/adapters/inbound/kafka"

// The consumer group the analytics projector reads under is NOT a constant of
// this package: it comes from the projector's ANALYTICS_CONSUMER_GROUP with no
// default (ADR-0038), is stable and shared, and stays distinct from any OLTP
// consumer group so the two pipelines track their offsets independently.

// analyticsDLQTopicSuffix names the dead-letter topic this consumer
// publishes a poison message to, relative to its OWN source topic
// (never a fixed constant) — mirroring order-management's
// RepromiseConsumer dlqTopicSuffix convention exactly, so an isolated
// test topic gets its own isolated DLQ topic for free.
const analyticsDLQTopicSuffix = ".dlq"

// maxAnalyticsHandlerAttempts bounds each of Run's two retryable
// stages (MarkProcessed, and the projection apply step) at up to this
// many total attempts each (ADR-0022 §DLQ): 1 initial attempt plus up
// to 2 retries.
const maxAnalyticsHandlerAttempts = 3

const (
	analyticsRetryInitialInterval = 100 * time.Millisecond
	analyticsRetryMaxInterval     = 2 * time.Second
)

// headerCarrier adapts a kafka-go header slice to OTel's
// propagation.TextMapCarrier so the producer's trace context can be read off a
// consumed message. It mirrors the outbound adapter's carrier (kept local so
// this inbound adapter does not depend on the outbound one).
type headerCarrier struct {
	headers []segmentio.Header
}

func (c headerCarrier) Get(key string) string {
	for _, h := range c.headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func (c headerCarrier) Set(string, string) {}

func (c headerCarrier) Keys() []string {
	keys := make([]string, 0, len(c.headers))
	for _, h := range c.headers {
		keys = append(keys, h.Key)
	}
	return keys
}

// analyticsEvent is the decoded form of one CloudEvents 1.0 message on the
// analytics topic: the context attributes this consumer needs (id for
// dedupe, full type for dispatch, time as the occurred-at instant) plus the
// payload decoded via DataAs.
type analyticsEvent struct {
	ID   string
	Type string
	Time time.Time
	Data analyticsData
}

// analyticsData is the union of fields the projecting event payloads carry.
// Each event type populates the subset it needs.
type analyticsData struct {
	AssociateId string `json:"associate_id"`
	PathId      string `json:"path_id"`
	ToPathId    string `json:"to_path_id"`
}

// isProjectingEventType reports whether the full CloudEvents type is one of
// the utilization/staffing-moving events this consumer projects. The rest
// (ShiftPlanProposed, ShiftPlanCommitted, and anything unrecognized) are
// acknowledged without touching the read model or the processed set.
func isProjectingEventType(eventType string) bool {
	switch eventType {
	case cloudevents.TypeAssociateShiftStarted, cloudevents.TypeAssociateShiftEnded,
		cloudevents.TypeAssociateBreakStarted, cloudevents.TypeAssociateBreakEnded, cloudevents.TypeAssociateCertified,
		cloudevents.TypeLaborAssigned, cloudevents.TypeLaborReassigned, cloudevents.TypePathUnderstaffed:
		return true
	default:
		return false
	}
}

// AnalyticsConsumer reads analytics events off the analytics topic and applies
// each to the labor ProjectionStore, exactly once per CloudEvents id despite Kafka's
// at-least-once delivery.
type AnalyticsConsumer struct {
	// Reader, when set, is used as-is (unit tests inject one); nil means Run
	// builds the real reader, after the topic wait (ADR-0045).
	Reader     *segmentio.Reader
	Projection report.ProjectionStore
	Processed  ports.ProcessedEvents
	Logger     *slog.Logger

	// dlqWriter publishes a poison message (ADR-0022 §DLQ) to
	// <topic>.dlq after Run's retries are exhausted. nil in a struct
	// literal built directly (as every existing HandleMessage-level
	// unit test does — they never reach Run's retry/DLQ path) —
	// dlqPublish itself guards against a nil writer so those tests
	// keep compiling and passing unchanged.
	dlqWriter *segmentio.Writer

	lazy lazyReader // builds the real reader after the wait
	wait topicWait  // ADR-0045: no group join before the topic exists
}

// NewAnalyticsConsumer constructs an AnalyticsConsumer reading topic from
// brokers under group (the projector's ANALYTICS_CONSUMER_GROUP: a stable,
// shared id with no default, ADR-0038; distinct from any OLTP consumer group
// so the two pipelines track their offsets independently). An empty group is a
// programming error here: the composition root refuses to boot without it.
// The dead-letter topic is always derived as topic+analyticsDLQTopicSuffix.
// Nothing dials Kafka and no group joins here: the reader is built by Run once
// the topic exists (ADR-0045).
func NewAnalyticsConsumer(brokers []string, topic, group string, projection report.ProjectionStore, processed ports.ProcessedEvents, logger *slog.Logger) *AnalyticsConsumer {
	if logger == nil {
		logger = slog.Default()
	}
	return &AnalyticsConsumer{
		lazy:       lazyReader{brokers: brokers, topic: topic, groupID: group},
		wait:       newTopicWait(brokers, topic, logger),
		Projection: projection,
		Processed:  processed,
		Logger:     logger,
		dlqWriter:  newAnalyticsDLQWriter(brokers, topic+analyticsDLQTopicSuffix),
	}
}

// dlqRequiredAcks makes a dead-letter write wait for every in-sync replica
// (ADR-0031).
const dlqRequiredAcks = segmentio.RequireAll

// newAnalyticsDLQWriter builds the synchronous writer for the analytics
// dead-letter topic.
func newAnalyticsDLQWriter(brokers []string, topic string) *segmentio.Writer {
	return &segmentio.Writer{
		Addr:  segmentio.TCP(brokers...),
		Topic: topic,
		// AllowAutoTopicCreation: the ".dlq" topic is only written on the
		// rare poison path, so it usually does not exist yet; without the
		// flag the first dead-letter write fails and stops the projector.
		AllowAutoTopicCreation: true,
		// BatchTimeout: kafka-go's 1s default caps a synchronous DLQ write at
		// ~1 msg/s. Same fix as every other fleet DLQ writer.
		BatchTimeout: 10 * time.Millisecond,
		// RequiredAcks: kafka-go defaults to RequireNone (acks=0), so the
		// broker never confirms the write and a broker blip silently drops
		// the poison message while the consumer commits past it (ADR-0031).
		RequiredAcks: dlqRequiredAcks,
	}
}

// Run first waits for the topic to exist (ADR-0045) and only then builds the
// reader and joins the group; a cancellation during the wait is a clean stop.
// It reads and handles messages until ctx is cancelled or the reader returns a
// fatal error. Each fetched message is handled (with retry/DLQ, see
// handleFetchedMessage) before its offset is committed, so one poison message
// can never wedge the partition. Only a commit failure or a DLQ publish
// failure aborts the loop.
//
// Cancelling ctx while a message is mid-handle is a clean stop (nil): the
// offset of that message was not committed, so it is redelivered on the next
// start and the processed-events dedupe absorbs the replay.
func (c *AnalyticsConsumer) Run(ctx context.Context) error {
	if err := c.wait.await(ctx); err != nil {
		if ctx.Err() != nil {
			return nil // stopped while waiting for the topic: a clean stop
		}
		return err
	}
	reader := c.Reader
	if reader == nil {
		reader = c.lazy.open()
	}
	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return nil
			}
			return err
		}
		if err := c.handleFetchedMessage(ctx, msg); err != nil {
			if ctx.Err() != nil && errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		}
	}
}

// reader returns the reader in use: the injected one, else the one Run built.
func (c *AnalyticsConsumer) reader() *segmentio.Reader {
	if c.Reader != nil {
		return c.Reader
	}
	return c.lazy.get()
}

// Close releases the underlying Kafka reader (the injected one, or the one
// Run built; none before Run is a no-op) and, if configured, the DLQ writer.
func (c *AnalyticsConsumer) Close() error {
	var readerErr error
	if r := c.reader(); r != nil {
		readerErr = r.Close()
	}
	if c.dlqWriter == nil {
		return readerErr
	}
	return errors.Join(readerErr, c.dlqWriter.Close())
}

// Handle processes one consumed message inside a "kafka.consume <topic>" span
// whose parent is the producer's span, read from the message headers, WITHOUT
// the retry/DLQ/commit wrapping Run applies — kept exactly as before ADR-0022
// so the propagation can be tested without a live broker. Run itself calls
// handleFetchedMessage below, which wraps this same span+decode shape with
// retry, DLQ publish, and CommitMessages.
func (c *AnalyticsConsumer) Handle(ctx context.Context, msg segmentio.Message) error {
	ctx, span := c.startConsumeSpan(ctx, msg)
	defer span.End()

	if err := c.HandleMessage(ctx, msg.Value); err != nil {
		safe := decodeerr.Safe(err)
		span.RecordError(safe)
		span.SetStatus(codes.Error, safe.Error())
		return err
	}
	return nil
}

// handleFetchedMessage is Run's per-message handler (ADR-0022 §DLQ). It
// decodes the envelope once (a malformed/unparseable envelope is dead-
// lettered immediately — no amount of retrying changes a decode error), then
// for a projecting event type marks it processed AT MOST ONCE (retried on
// its own, since MarkProcessed can itself hit a transient infra error, but
// NEVER called again once it has successfully recorded an answer — see the
// package doc comment for why re-calling it on a retry would silently skip
// re-applying a genuinely failed apply), and finally retries ONLY the
// projection-apply step up to maxAnalyticsHandlerAttempts times. Either a
// success or an exhausted-retries DLQ publish commits the offset — a bad
// message must never block every event behind it on this partition. A
// commit failure or a DLQ publish failure is the only thing that still
// aborts Run's loop.
func (c *AnalyticsConsumer) handleFetchedMessage(ctx context.Context, msg segmentio.Message) error {
	ctx, span := c.startConsumeSpan(ctx, msg)
	defer span.End()

	env, decodeErr := decodeAnalyticsEvent(msg.Value)
	if decodeErr != nil {
		return c.deadLetterAndCommit(ctx, span, msg, decodeErr)
	}
	if !isProjectingEventType(env.Type) {
		return c.commit(ctx, msg)
	}

	isNew, markErr := c.markProcessedWithRetry(ctx, env.ID)
	if markErr != nil {
		if ctx.Err() != nil {
			return ctx.Err() // shutting down: never dead-letter a message only cancellation interrupted
		}
		return c.deadLetterAndCommit(ctx, span, msg, markErr)
	}
	if !isNew {
		return c.commit(ctx, msg)
	}

	if applyErr := c.applyWithRetry(ctx, env); applyErr != nil {
		if ctx.Err() != nil {
			return ctx.Err() // shutting down: never dead-letter a message only cancellation interrupted
		}
		return c.deadLetterAndCommit(ctx, span, msg, applyErr)
	}
	return c.commit(ctx, msg)
}

// deadLetterAndCommit records cause on span, logs it at ERROR level, and
// publishes msg to the dead-letter topic before committing its offset
// either way.
func (c *AnalyticsConsumer) deadLetterAndCommit(ctx context.Context, span trace.Span, msg segmentio.Message, cause error) error {
	cause = decodeerr.Safe(cause)
	span.RecordError(cause)
	span.SetStatus(codes.Error, cause.Error())
	c.Logger.ErrorContext(ctx, "analytics: exhausted retries, sending to dead-letter topic",
		"topic", msg.Topic, "dlq_topic", msg.Topic+analyticsDLQTopicSuffix, "attempts", maxAnalyticsHandlerAttempts, "error", sanitizeErr(cause))

	if dlqErr := c.dlqPublish(ctx, msg, cause); dlqErr != nil {
		return fmt.Errorf("analytics: publish to dead-letter topic: %w", dlqErr)
	}
	return c.commit(ctx, msg)
}

// markProcessedWithRetry retries Processed.MarkProcessed up to
// maxAnalyticsHandlerAttempts times with jittered backoff — a momentary
// infra hiccup on the idempotency-gate insert heals itself without ever
// reaching the DLQ. It is safe to retry: MarkProcessed has not yet
// SUCCEEDED (recorded an answer) on any of the failed attempts, so a retry
// after an error is a fresh, correct attempt, not a duplicate mark.
func (c *AnalyticsConsumer) markProcessedWithRetry(ctx context.Context, eventId string) (bool, error) {
	policy := backoff.NewExponentialBackOff(
		backoff.WithInitialInterval(analyticsRetryInitialInterval),
		backoff.WithMaxInterval(analyticsRetryMaxInterval),
	)
	bounded := backoff.WithContext(backoff.WithMaxRetries(policy, maxAnalyticsHandlerAttempts-1), ctx)

	return backoff.RetryNotifyWithData(func() (bool, error) {
		return c.Processed.MarkProcessed(ctx, eventId)
	}, bounded, nil)
}

// applyWithRetry retries applyEvent up to maxAnalyticsHandlerAttempts
// times with jittered backoff, bounded by ctx's own deadline/cancellation —
// a transient blip in the projection store heals itself without ever
// reaching the DLQ. This is called EXACTLY ONCE per message by
// handleFetchedMessage, after MarkProcessed has already succeeded with
// isNew=true, so retrying it here never risks a duplicate MarkProcessed
// call.
func (c *AnalyticsConsumer) applyWithRetry(ctx context.Context, env analyticsEvent) error {
	policy := backoff.NewExponentialBackOff(
		backoff.WithInitialInterval(analyticsRetryInitialInterval),
		backoff.WithMaxInterval(analyticsRetryMaxInterval),
	)
	bounded := backoff.WithContext(backoff.WithMaxRetries(policy, maxAnalyticsHandlerAttempts-1), ctx)

	return backoff.Retry(func() error {
		return c.applyEvent(ctx, env)
	}, bounded)
}

// dlqPublish writes the raw, unmodified message payload plus error context
// (as headers, so the raw body stays byte-identical for a manual replay tool)
// to the dead-letter topic. A nil dlqWriter (a struct literal built directly
// by a HandleMessage-level unit test, which never exercises this path) is a
// documented no-op rather than a nil-pointer panic.
func (c *AnalyticsConsumer) dlqPublish(ctx context.Context, msg segmentio.Message, cause error) error {
	if c.dlqWriter == nil {
		return nil
	}
	headers := append([]segmentio.Header{}, msg.Headers...)
	headers = append(headers,
		segmentio.Header{Key: "x-dlq-source-topic", Value: []byte(msg.Topic)},
		segmentio.Header{Key: "x-dlq-error", Value: []byte(cause.Error())},
		segmentio.Header{Key: "x-dlq-failed-at", Value: []byte(time.Now().UTC().Format(time.RFC3339))},
	)
	return publishDeadLetter(ctx, msg.Topic+analyticsDLQTopicSuffix, segmentio.Message{
		Key:     msg.Key,
		Value:   msg.Value,
		Headers: headers,
	}, c.dlqWriter.WriteMessages)
}

// commit acknowledges msg so it is never redelivered. Only a commit failure
// itself aborts Run's loop.
func (c *AnalyticsConsumer) commit(ctx context.Context, msg segmentio.Message) error {
	return c.reader().CommitMessages(ctx, msg)
}

// startConsumeSpan extracts the producer's trace context from msg's headers
// and starts this adapter's "kafka.consume <topic>" child span.
func (c *AnalyticsConsumer) startConsumeSpan(ctx context.Context, msg segmentio.Message) (context.Context, trace.Span) {
	ctx = otel.GetTextMapPropagator().Extract(ctx, propagation.TextMapCarrier(headerCarrier{headers: msg.Headers}))
	return otel.Tracer(tracerName).Start(ctx,
		"kafka.consume "+msg.Topic,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			semconv.MessagingSystemKafka,
			semconv.MessagingDestinationName(msg.Topic),
			semconv.MessagingOperationName("process"),
		),
	)
}

// decodeAnalyticsEvent decodes raw as a CloudEvents 1.0 event and its data
// payload. Split out from HandleMessage/applyEvent so Run's retry logic can
// decode ONCE (an invalid event — legacy flat envelope, bad JSON, failed
// CloudEvents validation, undecodable data — is a permanent, not transient,
// failure; retrying it would never succeed) while still retrying the
// genuinely transient apply step separately.
func decodeAnalyticsEvent(raw []byte) (analyticsEvent, error) {
	e, err := cloudevents.Decode(raw)
	if err != nil {
		return analyticsEvent{}, fmt.Errorf("analytics: decode event: %w", err)
	}
	out := analyticsEvent{ID: e.ID(), Type: e.Type(), Time: e.Time()}
	if !isProjectingEventType(out.Type) {
		return out, nil
	}
	if err := e.DataAs(&out.Data); err != nil {
		return analyticsEvent{}, fmt.Errorf("analytics: decode %s data: %w", out.Type, decodeerr.Data(e, &analyticsData{}))
	}
	return out, nil
}

// applyEvent applies the matching projection method for env.Type. Callers
// must have already confirmed env.Type is a projecting type
// (isProjectingEventType) and that MarkProcessed reported isNew=true for
// env.ID — this method does not re-check either.
func (c *AnalyticsConsumer) applyEvent(ctx context.Context, env analyticsEvent) error {
	data := env.Data
	switch env.Type {
	case cloudevents.TypeAssociateShiftStarted:
		return c.Projection.ApplyShiftStarted(ctx, env.ID, data.AssociateId, env.Time)
	case cloudevents.TypeAssociateShiftEnded:
		return c.Projection.ApplyShiftEnded(ctx, env.ID, data.AssociateId, env.Time)
	case cloudevents.TypeAssociateBreakStarted:
		return c.Projection.ApplyBreakStarted(ctx, env.ID, data.AssociateId, env.Time)
	case cloudevents.TypeAssociateBreakEnded:
		return c.Projection.ApplyBreakEnded(ctx, env.ID, data.AssociateId, env.Time)
	case cloudevents.TypeAssociateCertified:
		return c.Projection.ApplyCertified(ctx, env.ID, data.AssociateId, env.Time)
	case cloudevents.TypeLaborAssigned:
		return c.Projection.ApplyLaborAssigned(ctx, env.ID, data.PathId, env.Time)
	case cloudevents.TypeLaborReassigned:
		return c.Projection.ApplyLaborReassigned(ctx, env.ID, data.ToPathId, env.Time)
	case cloudevents.TypePathUnderstaffed:
		return c.Projection.ApplyPathUnderstaffed(ctx, env.ID, data.PathId, env.Time)
	default:
		return nil
	}
}

// HandleMessage decodes raw as a CloudEvents 1.0 event and applies the
// matching projection method for its full `type`. Types outside the
// projection contract are ignored (and not marked processed). For a
// projecting event it dedupes on the CloudEvents id via ProcessedEvents
// before applying, so a redelivery is a no-op. It is exported separately from
// Run so tests can feed raw events without a live broker.
//
// This single call does its own one-shot decode + route + MarkProcessed +
// apply, unchanged from before ADR-0022 — Run's own handleFetchedMessage
// does NOT call this method in its retry loop (see the package doc comment
// for why re-calling MarkProcessed on every retry would be wrong); it
// reimplements the same steps with the mark and apply stages retried
// independently instead.
func (c *AnalyticsConsumer) HandleMessage(ctx context.Context, raw []byte) error {
	env, err := decodeAnalyticsEvent(raw)
	if err != nil {
		return err
	}

	if !isProjectingEventType(env.Type) {
		return nil
	}

	isNew, err := c.Processed.MarkProcessed(ctx, env.ID)
	if err != nil {
		return fmt.Errorf("analytics: mark processed: %w", err)
	}
	if !isNew {
		return nil
	}

	return c.applyEvent(ctx, env)
}
