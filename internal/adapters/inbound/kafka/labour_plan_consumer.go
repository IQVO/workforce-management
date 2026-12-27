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
	"github.com/claudioed/workforce-management/internal/application/usecases"
	"github.com/claudioed/workforce-management/internal/domain/labourplan"
	"github.com/claudioed/workforce-management/internal/domain/moverecommendation"
	"github.com/claudioed/workforce-management/internal/domain/shared"

	"github.com/claudioed/workforce-management/internal/adapters/decodeerr"
)

// LabourPlanTopic is warehouse-planning's integration topic (its ADR 0023).
// It also carries CapacityPlan*, Shortage/Bottleneck, WorkloadForecastReceived
// and LabourPlanDriftDetected: the labour-plan consumer acts only on
// cloudevents.TypeLabourPlanCommitted and commits past every other type.
const LabourPlanTopic = "warehouse.warehouse-planning.events"

// LabourPlanDLQTopicSuffix names the dead-letter topic relative to the
// consumed topic (<topic>.dlq), the same convention as the analytics
// consumer and the fleet's other durable consumers.
const LabourPlanDLQTopicSuffix = ".dlq"

// maxLabourPlanAttempts bounds the apply (claim + upsert, one unit of work):
// 1 attempt plus 2 retries. Retrying the whole unit is safe because a failed
// attempt rolls its claim back with it.
const maxLabourPlanAttempts = 3

// labourPlanReader is the subset of *segmentio.Reader the consumer uses, so
// tests can drive the loop without a broker.
type labourPlanReader interface {
	FetchMessage(ctx context.Context) (segmentio.Message, error)
	CommitMessages(ctx context.Context, msgs ...segmentio.Message) error
	Close() error
}

// labourPlanDLQ is the subset of *segmentio.Writer the dead-letter path uses.
type labourPlanDLQ interface {
	WriteMessages(ctx context.Context, msgs ...segmentio.Message) error
	Close() error
}

// labourPlanCommittedData is the CloudEvents data of LabourPlanCommitted
// (warehouse-planning ADR 0023 decision 2, snake_case). installed_stations
// and the optional shift_start are part of the contract but not kept here
// (ADR 0043 decision 1 stores heads, rate, hours, source and version), so
// they are not decoded. PlannedHeads is a pointer: a missing value is a
// broken contract, never zero heads.
type labourPlanCommittedData struct {
	SiteId           string  `json:"site_id"`
	ShiftId          string  `json:"shift_id"`
	PathId           string  `json:"path_id"`
	PlannedHeads     *int    `json:"planned_heads"`
	RateUnitsPerHour float64 `json:"rate_units_per_hour"`
	Hours            float64 `json:"hours"`
	HeadsSource      string  `json:"heads_source"`
	Version          int     `json:"version"`
}

// labourPlanMessage is one decoded message: relevant is false for every type
// other than LabourPlanCommitted.
type labourPlanMessage struct {
	id       string
	req      labourplan.Requirement
	relevant bool
	// projection is set for a PathProjectionUpdated (ADR 0049).
	projection *moverecommendation.Projection
}

// LabourPlanConsumer keeps the local copy of warehouse-planning's
// LabourPlanCommitted (ADR 0043 decision 1) on a stable, shared consumer group
// (LABOUR_PLAN_CONSUMER_GROUP, no default). Each message is handled before its
// offset is committed (at-least-once); the claim on the CloudEvents id makes a
// redelivery a no-op. A message that is not a valid CloudEvents event or that
// breaks the published contract (missing site/shift/path or heads, negative
// heads, version < 1) is dead-lettered to <topic>.dlq and committed past: the
// repo's convention for its durable consumers (the analytics projector), since
// a skipped requirement would silently leave the copy stale.
type LabourPlanConsumer struct {
	// reader, when set, is used as-is (unit tests inject one); nil means Run
	// builds the real reader, after the topic wait (ADR-0045).
	reader labourPlanReader
	dlq    labourPlanDLQ
	record *usecases.RecordLabourRequirement
	logger *slog.Logger
	// projections, when set, also applies PathProjectionUpdated (ADR 0049);
	// nil ignores the type like any other.
	projections *usecases.RecordProjection

	lazy lazyReader // builds the real reader after the wait
	wait topicWait  // ADR-0045: no group join before the topic exists
}

// NewLabourPlanConsumer reads topic from brokers under group, starting a new
// group at the earliest offset so a fresh copy sees the whole history. An
// empty group is a programming error: the composition root refuses to boot
// without LABOUR_PLAN_CONSUMER_GROUP. Nothing dials Kafka and no group joins
// here: the reader is built by Run once the topic exists (ADR-0045).
func NewLabourPlanConsumer(brokers []string, topic, group string, record *usecases.RecordLabourRequirement, logger *slog.Logger) *LabourPlanConsumer {
	c := newLabourPlanConsumer(nil, newLabourPlanDLQWriter(brokers, topic+LabourPlanDLQTopicSuffix), record, logger)
	c.lazy = lazyReader{brokers: brokers, topic: topic, groupID: group}
	c.wait = newTopicWait(brokers, topic, c.logger)
	return c
}

// WithProjections makes the consumer also apply PathProjectionUpdated. Call it
// before Run; nil leaves the type ignored.
func (c *LabourPlanConsumer) WithProjections(record *usecases.RecordProjection) *LabourPlanConsumer {
	c.projections = record
	return c
}

func newLabourPlanConsumer(reader labourPlanReader, dlq labourPlanDLQ, record *usecases.RecordLabourRequirement, logger *slog.Logger) *LabourPlanConsumer {
	if logger == nil {
		logger = slog.Default()
	}
	return &LabourPlanConsumer{reader: reader, dlq: dlq, record: record, logger: logger}
}

// newLabourPlanDLQWriter builds the synchronous dead-letter writer, with the
// same settings and reasons as the analytics one (auto-create the rarely
// written topic, 10ms batch, acks from every in-sync replica, ADR-0031).
func newLabourPlanDLQWriter(brokers []string, topic string) *segmentio.Writer {
	return &segmentio.Writer{
		Addr:                   segmentio.TCP(brokers...),
		Topic:                  topic,
		AllowAutoTopicCreation: true,
		BatchTimeout:           10 * time.Millisecond,
		RequiredAcks:           dlqRequiredAcks,
	}
}

// Run first waits for the topic to exist (ADR-0045) and only then builds the
// reader and joins the group. It consumes until ctx is cancelled (a clean stop,
// nil, also while still waiting) or a commit or dead-letter write fails. A
// message interrupted by cancellation is left uncommitted and redelivered on
// the next start.
func (c *LabourPlanConsumer) Run(ctx context.Context) error {
	if err := c.wait.await(ctx); err != nil {
		if ctx.Err() != nil {
			return nil // stopped while waiting for the topic: a clean stop
		}
		return err
	}
	if c.reader == nil {
		c.lazy.open()
	}
	for {
		msg, err := c.current().FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return nil
			}
			return err
		}
		if err := c.handleFetched(ctx, msg); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}

// current returns the reader in use: the injected one, else the one Run
// built. Only call it after Run opened the reader.
func (c *LabourPlanConsumer) current() labourPlanReader {
	if c.reader != nil {
		return c.reader
	}
	return c.lazy.get()
}

// Close releases the reader (the injected one, or the one Run built; none
// before Run is a no-op) and the dead-letter writer.
func (c *LabourPlanConsumer) Close() error {
	var readerErr error
	if c.reader != nil {
		readerErr = c.reader.Close()
	} else {
		readerErr = c.lazy.close()
	}
	return errors.Join(readerErr, c.dlq.Close())
}

// handleFetched decodes msg once, ignores every other type, applies a
// LabourPlanCommitted with bounded retry and commits the offset. A decode or
// contract failure is dead-lettered at once (no retry can fix it); an apply
// that keeps failing is dead-lettered after its retries, unless the failure
// is only the shutdown cancelling ctx.
func (c *LabourPlanConsumer) handleFetched(ctx context.Context, msg segmentio.Message) error {
	ctx, span := startLabourPlanSpan(ctx, msg)
	defer span.End()

	m, err := decodeLabourPlan(msg.Value)
	if err != nil {
		// An unusable projection is only our business when we consume it.
		if errors.Is(err, moverecommendation.ErrInvalidProjection) && c.projections == nil {
			return c.current().CommitMessages(ctx, msg)
		}
		return c.deadLetterLabourPlan(ctx, span, msg, err)
	}
	if !m.relevant || (m.projection != nil && c.projections == nil) {
		return c.current().CommitMessages(ctx, msg)
	}
	applied, err := c.recordWithRetry(ctx, m)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err() // shutting down: never dead-letter a message only cancellation interrupted
		}
		return c.deadLetterLabourPlan(ctx, span, msg, err)
	}
	c.logger.DebugContext(ctx, "labour plan: message handled", "event_id", sanitizeLog(m.id), "applied", applied,
		"site_code", sanitizeLog(m.req.Key.SiteCode), "shift_id", sanitizeLog(m.req.Key.ShiftId), "path_id", sanitizeLog(string(m.req.Key.PathId)), "version", m.req.Version)
	return c.current().CommitMessages(ctx, msg)
}

// recordWithRetry runs the claim + upsert unit of work up to
// maxLabourPlanAttempts times with jittered backoff, bounded by ctx.
func (c *LabourPlanConsumer) recordWithRetry(ctx context.Context, m labourPlanMessage) (bool, error) {
	policy := backoff.NewExponentialBackOff(
		backoff.WithInitialInterval(analyticsRetryInitialInterval),
		backoff.WithMaxInterval(analyticsRetryMaxInterval),
	)
	bounded := backoff.WithContext(backoff.WithMaxRetries(policy, maxLabourPlanAttempts-1), ctx)
	return backoff.RetryWithData(func() (bool, error) {
		applied, err := c.apply(ctx, m)
		if errors.Is(err, labourplan.ErrInvalidRequirement) || errors.Is(err, moverecommendation.ErrInvalidProjection) {
			return false, backoff.Permanent(err)
		}
		return applied, err
	}, bounded)
}

// apply runs the use case of the message's type.
func (c *LabourPlanConsumer) apply(ctx context.Context, m labourPlanMessage) (bool, error) {
	if m.projection != nil {
		return c.projections.Execute(ctx, m.id, *m.projection)
	}
	return c.record.Execute(ctx, m.id, m.req)
}

// deadLetterLabourPlan records cause, writes the raw message (plus error
// headers) to the dead-letter topic and commits past it.
func (c *LabourPlanConsumer) deadLetterLabourPlan(ctx context.Context, span trace.Span, msg segmentio.Message, cause error) error {
	cause = decodeerr.Safe(cause)
	span.RecordError(cause)
	span.SetStatus(codes.Error, cause.Error())
	c.logger.ErrorContext(ctx, "labour plan: sending message to the dead-letter topic",
		"topic", msg.Topic, "dlq_topic", msg.Topic+LabourPlanDLQTopicSuffix, "offset", msg.Offset, "partition", msg.Partition, "error", sanitizeErr(cause))
	if err := publishDeadLetter(ctx, msg.Topic+LabourPlanDLQTopicSuffix, segmentio.Message{Key: msg.Key, Value: msg.Value, Headers: dlqHeaders(msg, cause, time.Now())}, c.dlq.WriteMessages); err != nil {
		return fmt.Errorf("labour plan: publish to dead-letter topic: %w", err)
	}
	return c.current().CommitMessages(ctx, msg)
}

// decodeLabourPlan decodes raw as a CloudEvents 1.0 event. Any other type is
// returned as not relevant; a LabourPlanCommitted is mapped to a validated
// labourplan.Requirement (wire site_id stored as site_code, ADR 0035).
func decodeLabourPlan(raw []byte) (labourPlanMessage, error) {
	e, err := cloudevents.Decode(raw)
	if err != nil {
		return labourPlanMessage{}, fmt.Errorf("labour plan: decode event: %w", err)
	}
	if e.Type() == cloudevents.TypePathProjectionUpdated {
		return decodeProjection(e)
	}
	if e.Type() != cloudevents.TypeLabourPlanCommitted {
		return labourPlanMessage{}, nil
	}
	var d labourPlanCommittedData
	if err := e.DataAs(&d); err != nil {
		return labourPlanMessage{}, fmt.Errorf("%w: decode %s data: %w", labourplan.ErrInvalidRequirement, e.Type(), decodeerr.Data(e, &labourPlanCommittedData{}))
	}
	if d.PlannedHeads == nil {
		return labourPlanMessage{}, fmt.Errorf("%w: planned_heads is missing", labourplan.ErrInvalidRequirement)
	}
	req := labourplan.Requirement{
		Key:              labourplan.Key{SiteCode: d.SiteId, ShiftId: d.ShiftId, PathId: shared.PathId(d.PathId)},
		PlannedHeads:     *d.PlannedHeads,
		RateUnitsPerHour: d.RateUnitsPerHour,
		Hours:            d.Hours,
		HeadsSource:      labourplan.HeadsSource(d.HeadsSource),
		Version:          d.Version,
	}
	if err := req.Validate(); err != nil {
		return labourPlanMessage{}, err
	}
	return labourPlanMessage{id: e.ID(), req: req, relevant: true}, nil
}

// startLabourPlanSpan continues the producer's trace from msg's headers in a
// "kafka.consume <topic>" consumer span.
func startLabourPlanSpan(ctx context.Context, msg segmentio.Message) (context.Context, trace.Span) {
	ctx = otel.GetTextMapPropagator().Extract(ctx, propagation.TextMapCarrier(headerCarrier{headers: msg.Headers}))
	return otel.Tracer(tracerName).Start(ctx, "kafka.consume "+msg.Topic,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			semconv.MessagingSystemKafka,
			semconv.MessagingDestinationName(msg.Topic),
			semconv.MessagingOperationName("process"),
		),
	)
}
