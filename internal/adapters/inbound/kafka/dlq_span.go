package kafka

import (
	"context"

	segmentio "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
)

// publishDeadLetter runs write inside a "kafka.publish <topic>" producer span
// and replaces the message's trace context with that span's.
func publishDeadLetter(ctx context.Context, topic string, msg segmentio.Message, write func(context.Context, ...segmentio.Message) error) error {
	ctx, span := otel.Tracer(tracerName).Start(ctx, "kafka.publish "+topic,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			semconv.MessagingSystemKafka,
			semconv.MessagingDestinationName(topic),
			semconv.MessagingOperationName("publish"),
		),
	)
	defer span.End()

	msg.Headers = append([]segmentio.Header{}, msg.Headers...)
	if span.SpanContext().IsValid() {
		carrier := propagation.MapCarrier{}
		otel.GetTextMapPropagator().Inject(ctx, carrier)
		for key, value := range carrier {
			msg.Headers = withHeader(msg.Headers, key, value)
		}
	}
	err := write(ctx, msg)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	return err
}

func withHeader(headers []segmentio.Header, key, value string) []segmentio.Header {
	kept := headers[:0]
	for _, h := range headers {
		if h.Key != key {
			kept = append(kept, h)
		}
	}
	return append(kept, segmentio.Header{Key: key, Value: []byte(value)})
}
