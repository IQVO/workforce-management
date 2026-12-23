package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/cenkalti/backoff/v4"
	segmentio "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/claudioed/workforce-management/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/application/usecases"
	"github.com/claudioed/workforce-management/internal/domain/qualification"
)

// QualificationTopic is workforce-scheduling's integration topic (its ADR 0009).
// It also carries ShiftScheduled and ShiftCancelled: the qualification consumer
// acts only on cloudevents.TypeQualificationGranted and TypeQualificationRevoked
// and commits past every other type.
const QualificationTopic = "warehouse.workforce-scheduling.events"

// QualificationDLQTopicSuffix names the dead-letter topic relative to the
// consumed topic (<topic>.dlq), the convention of the fleet's durable consumers.
const QualificationDLQTopicSuffix = ".dlq"

// maxQualificationAttempts bounds the apply (claim + save, one unit of work):
// 1 attempt plus 2 retries. Retrying the whole unit is safe because a failed
// attempt rolls its claim back with it.
const maxQualificationAttempts = 3

// qualificationData is the CloudEvents data of both qualification events
// (workforce-scheduling ADR 0011 decision 13, snake_case). A revocation carries
// no window; occurred_at is part of the contract but not kept here.
type qualificationData struct {
	AssociateId   string `json:"associate_id"`
	Qualification string `json:"qualification"`
	ValidFrom     string `json:"valid_from"`
	ValidUntil    string `json:"valid_until"`
	Version       int    `json:"version"`
}

// qualificationMessage is one decoded message: relevant is false for every type
// other than a qualification grant or revocation.
type qualificationMessage struct {
	id       string
	rec      qualification.Record
	relevant bool
}

// QualificationConsumer keeps the local copy of workforce-scheduling's
// qualification events (ADR 0047) on a stable, shared consumer group
// (QUALIFICATION_CONSUMER_GROUP; unset means the consumer is not started). Each
// message is handled before its offset is committed (at-least-once); the claim
// on the CloudEvents id makes a redelivery a no-op, and the version guard keeps
// the highest version per associate and name. A message that is not a valid
// CloudEvents event or that breaks the published contract is dead-lettered to
// <topic>.dlq, counted as poison and committed past: it never stops the loop
// and never blocks the partition.
type QualificationConsumer struct {
	// reader, when set, is used as-is (unit tests inject one); nil means Run
	// builds the real reader, after the topic wait (ADR-0045).
	reader   labourPlanReader
	dlq      labourPlanDLQ
	record   *usecases.RecordQualification
	observer ports.QualificationObserver
	logger   *slog.Logger
	now      func() time.Time

	lazy lazyReader // builds the real reader after the wait
	wait topicWait  // ADR-0045: no group join before the topic exists
}

// NewQualificationConsumer reads topic from brokers under group, starting a new
// group at the earliest offset so a fresh copy sees the whole history. An empty
// group is a programming error: the composition root starts no consumer
// without QUALIFICATION_CONSUMER_GROUP. observer may be nil. Nothing dials
// Kafka and no group joins here: the reader is built by Run once the topic
// exists (ADR-0045).
func NewQualificationConsumer(brokers []string, topic, group string, record *usecases.RecordQualification, observer ports.QualificationObserver, logger *slog.Logger) *QualificationConsumer {
	c := newQualificationConsumer(nil, newQualificationDLQWriter(brokers, topic+QualificationDLQTopicSuffix), record, observer, logger)
	c.lazy = lazyReader{brokers: brokers, topic: topic, groupID: group}
	c.wait = newTopicWait(brokers, topic, c.logger)
	return c
}

func newQualificationConsumer(reader labourPlanReader, dlq labourPlanDLQ, record *usecases.RecordQualification, observer ports.QualificationObserver, logger *slog.Logger) *QualificationConsumer {
	if logger == nil {
		logger = slog.Default()
	}
	return &QualificationConsumer{reader: reader, dlq: dlq, record: record, observer: observer, logger: logger, now: time.Now}
}

// newQualificationDLQWriter builds the synchronous dead-letter writer with the
// settings and reasons of the other consumers (auto-create the rarely written
// topic, 10ms batch, acks from every in-sync replica, ADR-0031).
func newQualificationDLQWriter(brokers []string, topic string) *segmentio.Writer {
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
func (c *QualificationConsumer) Run(ctx context.Context) error {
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

// current returns the reader in use: the injected one, else the one Run built.
func (c *QualificationConsumer) current() labourPlanReader {
	if c.reader != nil {
		return c.reader
	}
	return c.lazy.get()
}

// Close releases the reader (the injected one, or the one Run built; none
// before Run is a no-op) and the dead-letter writer.
func (c *QualificationConsumer) Close() error {
	var readerErr error
	if c.reader != nil {
		readerErr = c.reader.Close()
	} else {
		readerErr = c.lazy.close()
	}
	return errors.Join(readerErr, c.dlq.Close())
}

// handleFetched decodes msg once, ignores every other type, applies a
// qualification event with bounded retry and commits the offset. A decode or
// contract failure is dead-lettered at once (no retry can fix it); an apply
// that keeps failing is dead-lettered after its retries, unless the failure is
// only the shutdown cancelling ctx.
func (c *QualificationConsumer) handleFetched(ctx context.Context, msg segmentio.Message) error {
	ctx, span := startLabourPlanSpan(ctx, msg)
	defer span.End()

	m, err := decodeQualification(msg.Value)
	if err != nil {
		return c.deadLetterQualification(ctx, span, msg, err)
	}
	if !m.relevant {
		return c.current().CommitMessages(ctx, msg)
	}
	outcome, err := c.recordWithRetry(ctx, m)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err() // shutting down: never dead-letter a message only cancellation interrupted
		}
		return c.deadLetterQualification(ctx, span, msg, err)
	}
	c.observeHandled(ctx, outcome)
	c.logger.DebugContext(ctx, "qualification: message handled", "event_id", sanitizeLog(m.id), "outcome", outcome,
		"associate_id", sanitizeLog(string(m.rec.Key.AssociateId)), "version", m.rec.Version, "revoked", m.rec.Revoked)
	return c.current().CommitMessages(ctx, msg)
}

// observeHandled counts the message and, when it changed the copy, stamps the
// last-applied gauge.
func (c *QualificationConsumer) observeHandled(ctx context.Context, outcome string) {
	if c.observer == nil {
		return
	}
	c.observer.MessageHandled(ctx, outcome)
	if outcome == usecases.OutcomeApplied || outcome == usecases.OutcomeTombstoned {
		c.observer.Applied(ctx, c.now())
	}
}

// recordWithRetry runs the claim + save unit of work up to
// maxQualificationAttempts times with jittered backoff, bounded by ctx.
func (c *QualificationConsumer) recordWithRetry(ctx context.Context, m qualificationMessage) (string, error) {
	policy := backoff.NewExponentialBackOff(
		backoff.WithInitialInterval(analyticsRetryInitialInterval),
		backoff.WithMaxInterval(analyticsRetryMaxInterval),
	)
	bounded := backoff.WithContext(backoff.WithMaxRetries(policy, maxQualificationAttempts-1), ctx)
	return backoff.RetryWithData(func() (string, error) {
		outcome, err := c.record.Execute(ctx, m.id, m.rec)
		if errors.Is(err, qualification.ErrInvalidRecord) {
			return "", backoff.Permanent(err)
		}
		return outcome, err
	}, bounded)
}

// deadLetterQualification records cause, writes the raw message (plus error
// headers) to the dead-letter topic, counts it as poison and commits past it.
func (c *QualificationConsumer) deadLetterQualification(ctx context.Context, span trace.Span, msg segmentio.Message, cause error) error {
	span.RecordError(cause)
	span.SetStatus(codes.Error, cause.Error())
	c.logger.ErrorContext(ctx, "qualification: sending message to the dead-letter topic",
		"topic", msg.Topic, "dlq_topic", msg.Topic+QualificationDLQTopicSuffix, "offset", msg.Offset, "partition", msg.Partition, "error", sanitizeErr(cause))
	headers := append([]segmentio.Header{}, msg.Headers...)
	headers = append(headers,
		segmentio.Header{Key: "x-dlq-source-topic", Value: []byte(msg.Topic)},
		segmentio.Header{Key: "x-dlq-error", Value: []byte(cause.Error())},
		segmentio.Header{Key: "x-dlq-failed-at", Value: []byte(c.now().UTC().Format(time.RFC3339))},
	)
	if err := c.dlq.WriteMessages(ctx, segmentio.Message{Key: msg.Key, Value: msg.Value, Headers: headers}); err != nil {
		return fmt.Errorf("qualification: publish to dead-letter topic: %w", err)
	}
	if c.observer != nil {
		c.observer.MessageHandled(ctx, usecases.OutcomePoison)
	}
	return c.current().CommitMessages(ctx, msg)
}

// decodeQualification decodes raw as a CloudEvents 1.0 event. Any other type is
// returned as not relevant; a QualificationGranted or QualificationRevoked is
// mapped to a validated qualification.Record. The qualification name is kept
// exactly as published: never trimmed, never case-folded.
func decodeQualification(raw []byte) (qualificationMessage, error) {
	e, err := cloudevents.Decode(raw)
	if err != nil {
		return qualificationMessage{}, fmt.Errorf("qualification: decode event: %w", err)
	}
	granted := e.Type() == cloudevents.TypeQualificationGranted
	if !granted && e.Type() != cloudevents.TypeQualificationRevoked {
		return qualificationMessage{}, nil
	}
	var d qualificationData
	if err := e.DataAs(&d); err != nil {
		return qualificationMessage{}, fmt.Errorf("%w: decode %s data: %w", qualification.ErrInvalidRecord, e.Type(), err)
	}
	var rec qualification.Record
	if granted {
		rec, err = qualification.NewGrant(d.AssociateId, d.Qualification, d.ValidFrom, d.ValidUntil, d.Version)
	} else {
		rec, err = qualification.NewRevocation(d.AssociateId, d.Qualification, d.Version)
	}
	if err != nil {
		return qualificationMessage{}, err
	}
	return qualificationMessage{id: e.ID(), rec: rec, relevant: true}, nil
}
