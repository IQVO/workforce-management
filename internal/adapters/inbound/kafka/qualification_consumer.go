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

	"github.com/claudioed/workforce-management/internal/adapters/decodeerr"
)

// QualificationTopic is workforce-scheduling's integration topic (its ADR 0009).
// It also carries ShiftScheduled and ShiftCancelled: the qualification consumer
// acts only on cloudevents.TypeQualificationGranted and TypeQualificationRevoked
// and commits past every other type.
const QualificationTopic = "warehouse.workforce-scheduling.events"

// QualificationDLQTopicSuffix names the dead-letter topic relative to the
// consumed topic (<topic>.dlq), the convention of the fleet's durable consumers.
const QualificationDLQTopicSuffix = ".dlq"

// The backoff between two attempts to apply one message (claim + save, one unit
// of work; retrying the whole unit is safe because a failed attempt rolls its
// claim back with it). A failure that is not the message's fault (the database
// is unreachable, a timeout, a failover) is retried for as long as the consumer
// lives, never parked: a lost revocation would leave an associate qualified.
// The wait grows from the initial interval to the cap and stays there.
const (
	qualificationRetryInitial = 500 * time.Millisecond
	qualificationRetryMax     = 30 * time.Second
)

// The only dataschema version this consumer reads: a breaking change of the
// producer is a new .v2 type with its own dataschema (its AsyncAPI), not a
// mutation of this one.
const (
	qualificationSchemaVersion = 1
	qualificationSchemaRepo    = "workforce-scheduling"
)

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
// and never blocks the partition. A message the database could not take for a
// reason of its own (it is down, slow or failing over) is NOT dead-lettered: it
// is retried with a capped backoff and its offset stays uncommitted until it
// is applied (ADR 0047).
type QualificationConsumer struct {
	// reader, when set, is used as-is (unit tests inject one); nil means Run
	// builds the real reader, after the topic wait (ADR-0045).
	reader   labourPlanReader
	dlq      labourPlanDLQ
	record   *usecases.RecordQualification
	observer ports.QualificationObserver
	logger   *slog.Logger
	now      func() time.Time

	// retryInitial and retryMax shape the backoff between two attempts to
	// apply one message; tests shorten them.
	retryInitial, retryMax time.Duration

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
	return &QualificationConsumer{reader: reader, dlq: dlq, record: record, observer: observer, logger: logger, now: time.Now,
		retryInitial: qualificationRetryInitial, retryMax: qualificationRetryMax}
}

// Group is the consumer group this consumer joins: the value of
// QUALIFICATION_CONSUMER_GROUP it was built with.
func (c *QualificationConsumer) Group() string { return c.lazy.groupID }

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
// qualification event and commits the offset. A decode or contract failure, and
// a write the store refuses because of the data (SQLSTATE class 22 or 23), is
// dead-lettered at once: no retry can fix it. Any other apply failure is
// retried until it succeeds or the consumer is stopped: it is never
// dead-lettered and its offset is never committed before it is applied.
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
		"version", m.rec.Version, "revoked", m.rec.Revoked)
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

// recordWithRetry runs the claim + save unit of work until it succeeds, with a
// jittered backoff that grows to a cap, for as long as ctx lives. It gives up
// at once, returning the error, only when no retry can help: the record breaks
// the contract or the store refuses the data itself (isPermanentApply).
func (c *QualificationConsumer) recordWithRetry(ctx context.Context, m qualificationMessage) (string, error) {
	policy := backoff.NewExponentialBackOff(
		backoff.WithInitialInterval(c.retryInitial),
		backoff.WithMaxInterval(c.retryMax),
		backoff.WithMaxElapsedTime(0), // never give up on a message the database merely could not take
	)
	attempt := 0
	return backoff.RetryNotifyWithData(func() (string, error) {
		attempt++
		outcome, err := c.record.Execute(ctx, m.id, m.rec)
		if err != nil && isPermanentApply(err) {
			return "", backoff.Permanent(err)
		}
		return outcome, err
	}, backoff.WithContext(policy, ctx), func(err error, wait time.Duration) {
		c.logger.WarnContext(ctx, "qualification: applying the message failed, retrying; the offset stays uncommitted",
			"event_id", sanitizeLog(m.id), "attempt", attempt, "retry_in", wait, "error", sanitizeErr(decodeerr.Safe(err)))
		if c.observer != nil {
			c.observer.MessageHandled(ctx, usecases.OutcomeRetried)
		}
	})
}

// isPermanentApply tells a failure that no retry can fix (the record breaks the
// contract, or the store refused the data itself) from one that is the
// environment's (connection, timeout, serialization, failover, anything else).
func isPermanentApply(err error) bool {
	return errors.Is(err, qualification.ErrInvalidRecord) || errors.Is(err, ports.ErrStoreRejected)
}

// deadLetterQualification records cause, writes the raw message (plus error
// headers) to the dead-letter topic, counts it as poison and commits past it.
func (c *QualificationConsumer) deadLetterQualification(ctx context.Context, span trace.Span, msg segmentio.Message, cause error) error {
	cause = decodeerr.Safe(cause)
	span.RecordError(cause)
	span.SetStatus(codes.Error, cause.Error())
	c.logger.ErrorContext(ctx, "qualification: sending message to the dead-letter topic",
		"topic", msg.Topic, "dlq_topic", msg.Topic+QualificationDLQTopicSuffix, "offset", msg.Offset, "partition", msg.Partition, "error", sanitizeErr(cause))
	if err := publishDeadLetter(ctx, msg.Topic+QualificationDLQTopicSuffix, segmentio.Message{Key: msg.Key, Value: msg.Value, Headers: dlqHeaders(msg, cause, c.now())}, c.dlq.WriteMessages); err != nil {
		return fmt.Errorf("qualification: publish to dead-letter topic: %w", err)
	}
	if c.observer != nil {
		c.observer.MessageHandled(ctx, usecases.OutcomePoison)
	}
	return c.current().CommitMessages(ctx, msg)
}

// decodeQualification decodes raw as a CloudEvents 1.0 event. Any other type is
// returned as not relevant; a QualificationGranted or QualificationRevoked is
// checked against the contract (the v1 dataschema of its own type, the subject
// equal to the associate id) and mapped to a validated qualification.Record.
// The qualification name is kept exactly as published: never trimmed, never
// case-folded.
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
		return qualificationMessage{}, fmt.Errorf("%w: decode %s data: %w", qualification.ErrInvalidRecord, e.Type(), decodeerr.Data(e, &qualificationData{}))
	}
	eventName := "QualificationRevoked"
	if granted {
		eventName = "QualificationGranted"
	}
	if want := cloudevents.ForeignDataSchema(qualificationSchemaRepo, cloudevents.StreamEvents, eventName, qualificationSchemaVersion); e.DataSchema() != want {
		return qualificationMessage{}, fmt.Errorf("%w: unexpected dataschema, want %q", qualification.ErrInvalidRecord, want)
	}
	if e.Subject() != d.AssociateId {
		return qualificationMessage{}, fmt.Errorf("%w: the subject is not the associate id (the producer's ordering key)", qualification.ErrInvalidRecord)
	}
	var rec qualification.Record
	if granted {
		rec, err = qualification.NewGrant(d.AssociateId, d.Qualification, d.ValidFrom, d.ValidUntil, d.Version)
	} else {
		rec, err = qualification.NewRevocation(d.AssociateId, d.Qualification, d.Version)
	}
	if err != nil {
		return qualificationMessage{}, decodeerr.Reason(err, "the qualification record breaks the contract")
	}
	return qualificationMessage{id: e.ID(), rec: rec, relevant: true}, nil
}
