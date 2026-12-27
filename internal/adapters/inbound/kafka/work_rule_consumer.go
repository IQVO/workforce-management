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

	"github.com/claudioed/workforce-management/internal/adapters/decodeerr"
	"github.com/claudioed/workforce-management/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/application/usecases"
	"github.com/claudioed/workforce-management/internal/domain/workrule"
)

// WorkRuleTopic is workforce-scheduling's integration topic, the one the
// qualification consumer reads (its ADR 0009), under this consumer's own group.
// The work-rule consumer acts only on cloudevents.TypeWorkRulePolicyChanged and
// commits past every other type of the topic.
const WorkRuleTopic = QualificationTopic

// WorkRuleDLQTopicSuffix names the dead-letter topic relative to the consumed
// topic (<topic>.dlq), shared with the qualification consumer's.
const WorkRuleDLQTopicSuffix = QualificationDLQTopicSuffix

// The backoff between two attempts to apply one message, as the qualification
// consumer's (ADR 0047): a failure that is not the message's fault is retried
// for as long as the consumer lives, never parked.
const (
	workRuleRetryInitial = 500 * time.Millisecond
	workRuleRetryMax     = 30 * time.Second
)

// The only dataschema version this consumer reads.
const (
	workRuleSchemaVersion = 1
	workRuleSchemaRepo    = "workforce-scheduling"
	workRuleEventName     = "WorkRulePolicyChanged"
)

// workRuleData is the part of the CloudEvents data of WorkRulePolicyChanged this
// context uses (workforce-scheduling ADR 0012 decision 13, snake_case): the site,
// its longest shift and the version. The other four values of the policy and
// occurred_at are part of the contract and deliberately not read.
type workRuleData struct {
	Site            string `json:"site"`
	MaxShiftMinutes int    `json:"max_shift_minutes"`
	Version         int    `json:"version"`
}

// workRuleMessage is one decoded message: relevant is false for every type other
// than a work-rule policy change.
type workRuleMessage struct {
	id       string
	policy   workrule.Policy
	relevant bool
}

// WorkRuleConsumer keeps the local copy of workforce-scheduling's work-rule
// policy (ADR 0051) on a stable, shared consumer group of its own
// (WORK_RULE_CONSUMER_GROUP; unset means the consumer is not started). It
// mirrors the QualificationConsumer exactly: each message is handled before its
// offset is committed (at-least-once); the claim on the CloudEvents id makes a
// redelivery a no-op and the version guard keeps the highest version per site. A
// message that is not a valid CloudEvents event or that breaks the published
// contract (a value outside the producer's documented limits included) is
// dead-lettered to <topic>.dlq, counted as poison and committed past. A message
// the database could not take for a reason of its own is NOT dead-lettered: it
// is retried with a capped backoff and its offset stays uncommitted.
type WorkRuleConsumer struct {
	// reader, when set, is used as-is (unit tests inject one); nil means Run
	// builds the real reader, after the topic wait (ADR-0045).
	reader   labourPlanReader
	dlq      labourPlanDLQ
	record   *usecases.RecordWorkRulePolicy
	observer ports.WorkRuleObserver
	logger   *slog.Logger
	now      func() time.Time

	// retryInitial and retryMax shape the backoff between two attempts to apply
	// one message; tests shorten them.
	retryInitial, retryMax time.Duration

	lazy lazyReader // builds the real reader after the wait
	wait topicWait  // ADR-0045: no group join before the topic exists
}

// NewWorkRuleConsumer reads topic from brokers under group, starting a new group
// at the earliest offset so a fresh copy sees the whole history. An empty group
// is a programming error: the composition root starts no consumer without
// WORK_RULE_CONSUMER_GROUP. observer may be nil. Nothing dials Kafka and no
// group joins here: the reader is built by Run once the topic exists (ADR-0045).
func NewWorkRuleConsumer(brokers []string, topic, group string, record *usecases.RecordWorkRulePolicy, observer ports.WorkRuleObserver, logger *slog.Logger) *WorkRuleConsumer {
	c := newWorkRuleConsumer(nil, newQualificationDLQWriter(brokers, topic+WorkRuleDLQTopicSuffix), record, observer, logger)
	c.lazy = lazyReader{brokers: brokers, topic: topic, groupID: group}
	c.wait = newTopicWait(brokers, topic, c.logger)
	return c
}

func newWorkRuleConsumer(reader labourPlanReader, dlq labourPlanDLQ, record *usecases.RecordWorkRulePolicy, observer ports.WorkRuleObserver, logger *slog.Logger) *WorkRuleConsumer {
	if logger == nil {
		logger = slog.Default()
	}
	return &WorkRuleConsumer{reader: reader, dlq: dlq, record: record, observer: observer, logger: logger, now: time.Now,
		retryInitial: workRuleRetryInitial, retryMax: workRuleRetryMax}
}

// Group is the consumer group this consumer joins: the value of
// WORK_RULE_CONSUMER_GROUP it was built with.
func (c *WorkRuleConsumer) Group() string { return c.lazy.groupID }

// Run first waits for the topic to exist (ADR-0045) and only then builds the
// reader and joins the group. It consumes until ctx is cancelled (a clean stop,
// nil, also while still waiting) or a commit or dead-letter write fails. A
// message interrupted by cancellation is left uncommitted and redelivered on the
// next start.
func (c *WorkRuleConsumer) Run(ctx context.Context) error {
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
func (c *WorkRuleConsumer) current() labourPlanReader {
	if c.reader != nil {
		return c.reader
	}
	return c.lazy.get()
}

// Close releases the reader (the injected one, or the one Run built; none before
// Run is a no-op) and the dead-letter writer.
func (c *WorkRuleConsumer) Close() error {
	var readerErr error
	if c.reader != nil {
		readerErr = c.reader.Close()
	} else {
		readerErr = c.lazy.close()
	}
	return errors.Join(readerErr, c.dlq.Close())
}

// handleFetched decodes msg once, ignores every other type, applies a policy
// change and commits the offset. A decode or contract failure, and a write the
// store refuses because of the data (SQLSTATE class 22 or 23), is dead-lettered
// at once: no retry can fix it. Any other apply failure is retried until it
// succeeds or the consumer is stopped: never dead-lettered, offset never
// committed before it is applied.
func (c *WorkRuleConsumer) handleFetched(ctx context.Context, msg segmentio.Message) error {
	ctx, span := startLabourPlanSpan(ctx, msg)
	defer span.End()

	m, err := decodeWorkRule(msg.Value)
	if err != nil {
		return c.deadLetter(ctx, span, msg, err)
	}
	if !m.relevant {
		return c.current().CommitMessages(ctx, msg)
	}
	outcome, err := c.recordWithRetry(ctx, m)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err() // shutting down: never dead-letter a message only cancellation interrupted
		}
		return c.deadLetter(ctx, span, msg, err)
	}
	if c.observer != nil {
		c.observer.MessageHandled(ctx, outcome)
		if outcome == usecases.OutcomeApplied {
			c.observer.Applied(ctx, c.now())
		}
	}
	c.logger.DebugContext(ctx, "work rule: message handled", "event_id", sanitizeLog(m.id), "outcome", outcome, "version", m.policy.Version)
	return c.current().CommitMessages(ctx, msg)
}

// recordWithRetry runs the claim + save unit of work until it succeeds, with a
// jittered backoff that grows to a cap, for as long as ctx lives. It gives up at
// once, returning the error, only when no retry can help: the policy breaks the
// contract or the store refuses the data itself.
func (c *WorkRuleConsumer) recordWithRetry(ctx context.Context, m workRuleMessage) (string, error) {
	policy := backoff.NewExponentialBackOff(
		backoff.WithInitialInterval(c.retryInitial),
		backoff.WithMaxInterval(c.retryMax),
		backoff.WithMaxElapsedTime(0), // never give up on a message the database merely could not take
	)
	attempt := 0
	return backoff.RetryNotifyWithData(func() (string, error) {
		attempt++
		outcome, err := c.record.Execute(ctx, m.id, m.policy)
		if err != nil && (errors.Is(err, workrule.ErrInvalidPolicy) || errors.Is(err, ports.ErrStoreRejected)) {
			return "", backoff.Permanent(err)
		}
		return outcome, err
	}, backoff.WithContext(policy, ctx), func(err error, wait time.Duration) {
		c.logger.WarnContext(ctx, "work rule: applying the message failed, retrying; the offset stays uncommitted",
			"event_id", sanitizeLog(m.id), "attempt", attempt, "retry_in", wait, "error", sanitizeErr(decodeerr.Safe(err)))
		if c.observer != nil {
			c.observer.MessageHandled(ctx, usecases.OutcomeRetried)
		}
	})
}

// deadLetter records cause, writes the raw message (plus error headers) to the
// dead-letter topic, counts it as poison and commits past it.
func (c *WorkRuleConsumer) deadLetter(ctx context.Context, span trace.Span, msg segmentio.Message, cause error) error {
	cause = c.recordPoison(ctx, span, msg, cause)
	if err := publishDeadLetter(ctx, msg.Topic+WorkRuleDLQTopicSuffix, segmentio.Message{Key: msg.Key, Value: msg.Value, Headers: dlqHeaders(msg, cause, c.now())}, c.dlq.WriteMessages); err != nil {
		return fmt.Errorf("work rule: publish to dead-letter topic: %w", err)
	}
	if c.observer != nil {
		c.observer.MessageHandled(ctx, usecases.OutcomePoison)
	}
	return c.current().CommitMessages(ctx, msg)
}

// recordPoison notes cause on the span and the log, described by kind and never
// quoting the payload, and returns it in that safe form.
func (c *WorkRuleConsumer) recordPoison(ctx context.Context, span trace.Span, msg segmentio.Message, cause error) error {
	cause = decodeerr.Safe(cause)
	span.RecordError(cause)
	span.SetStatus(codes.Error, cause.Error())
	c.logger.ErrorContext(ctx, "work rule: sending message to the dead-letter topic",
		"topic", msg.Topic, "dlq_topic", msg.Topic+WorkRuleDLQTopicSuffix, "offset", msg.Offset, "partition", msg.Partition, "error", sanitizeErr(cause))
	return cause
}

// decodeWorkRule decodes raw as a CloudEvents 1.0 event. Any other type is
// returned as not relevant; a WorkRulePolicyChanged is checked against the
// contract (the v1 dataschema of its own type, the subject equal to the site)
// and mapped to a validated workrule.Policy, whose limits are the producer's own
// (max_shift_minutes 60..960): anything outside is malformed.
func decodeWorkRule(raw []byte) (workRuleMessage, error) {
	e, err := cloudevents.Decode(raw)
	if err != nil {
		return workRuleMessage{}, fmt.Errorf("work rule: decode event: %w", err)
	}
	if e.Type() != cloudevents.TypeWorkRulePolicyChanged {
		return workRuleMessage{}, nil
	}
	var d workRuleData
	if err := e.DataAs(&d); err != nil {
		return workRuleMessage{}, fmt.Errorf("%w: decode %s data: %w", workrule.ErrInvalidPolicy, e.Type(), decodeerr.Data(e, &workRuleData{}))
	}
	if want := cloudevents.ForeignDataSchema(workRuleSchemaRepo, cloudevents.StreamEvents, workRuleEventName, workRuleSchemaVersion); e.DataSchema() != want {
		return workRuleMessage{}, fmt.Errorf("%w: unexpected dataschema, want %q", workrule.ErrInvalidPolicy, want)
	}
	if e.Subject() != d.Site {
		return workRuleMessage{}, fmt.Errorf("%w: the subject is not the site (the producer's ordering key)", workrule.ErrInvalidPolicy)
	}
	p, err := workrule.NewPolicy(d.Site, d.MaxShiftMinutes, d.Version)
	if err != nil {
		return workRuleMessage{}, decodeerr.Reason(err, "the work rule policy breaks the contract")
	}
	return workRuleMessage{id: e.ID(), policy: p, relevant: true}, nil
}
