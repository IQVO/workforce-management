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

// startProducerSpan starts the "kafka.publish <topic>" span of one message and
// puts its context in the message headers. The parent is the context already
// in those headers (stored with an outbox row), else ctx's span.
func startProducerSpan(ctx context.Context, topic string, msg *segmentio.Message) trace.Span {
	propagator := otel.GetTextMapPropagator()
	// Set rewrites the slice in place: never touch the caller's headers.
	msg.Headers = append([]segmentio.Header{}, msg.Headers...)
	carrier := headerCarrier{headers: &msg.Headers}
	ctx = propagator.Extract(ctx, propagation.TextMapCarrier(carrier))
	ctx, span := otel.Tracer(tracerName).Start(ctx, "kafka.publish "+topic,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			semconv.MessagingSystemKafka,
			semconv.MessagingOperationName("publish"),
			semconv.MessagingDestinationName(topic),
		),
	)
	if span.SpanContext().IsValid() {
		propagator.Inject(ctx, propagation.TextMapCarrier(carrier))
	}
	return span
}

// endProducerSpans records err, if any, and ends every span.
func endProducerSpans(spans []trace.Span, err error) {
	for _, span := range spans {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}
}
