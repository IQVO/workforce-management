package kafka

import (
	"context"
	"fmt"

	segmentio "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/trace"
)

// RelaySink writes already-encoded outbox messages to whichever topic each
// one names. It is what postgres.OutboxRelay drains into (ADR 0016).
//
// Unlike Publisher and AnalyticsPublisher its Writer has NO fixed Topic:
// kafka-go requires exactly one of Writer.Topic / Message.Topic to be set,
// and a single relay has to serve both warehouse.workforce.events and
// warehouse.workforce.analytics from one outbox table, so the topic rides on
// each message instead.
type RelaySink struct {
	writer Writer
}

// NewRelaySink constructs a RelaySink over brokers with a topic-less writer.
func NewRelaySink(brokers []string) *RelaySink {
	return NewRelaySinkWithWriter(&segmentio.Writer{
		BatchTimeout:           syncWriterBatchTimeout,
		RequiredAcks:           syncWriterRequiredAcks,
		Addr:                   segmentio.TCP(brokers...),
		Balancer:               &segmentio.Hash{},
		AllowAutoTopicCreation: true,
	})
}

// NewRelaySinkWithWriter constructs a RelaySink over an explicit Writer (a
// fake in tests). The writer must NOT have a Topic set.
func NewRelaySinkWithWriter(writer Writer) *RelaySink {
	return &RelaySink{writer: writer}
}

// Send writes msgs in one WriteMessages call, each addressed to its own
// Encoded.Topic and each inside its own producer span, parented on the trace
// context persisted with its outbox row (not on the relay's).
func (s *RelaySink) Send(ctx context.Context, msgs ...Encoded) error {
	if len(msgs) == 0 {
		return nil
	}
	for i, m := range msgs {
		if m.Topic == "" {
			return fmt.Errorf("kafka relay sink: message %d (%s) has no topic", i, m.EventType)
		}
	}

	out := make([]segmentio.Message, len(msgs))
	spans := make([]trace.Span, len(msgs))
	for i, m := range msgs {
		out[i] = m.message(true)
		spans[i] = startProducerSpan(ctx, m.Topic, &out[i])
	}
	err := s.writer.WriteMessages(ctx, out...)
	endProducerSpans(spans, err)
	if err != nil {
		return fmt.Errorf("kafka relay sink: write %d message(s): %w", len(out), err)
	}
	return nil
}

// Close releases the underlying Kafka writer.
func (s *RelaySink) Close() error {
	if w, ok := s.writer.(*segmentio.Writer); ok {
		return w.Close()
	}
	return nil
}
