package kafka

import (
	"time"

	segmentio "github.com/segmentio/kafka-go"
)

// dlqHeaders is the header set of a dead letter: the headers the message came
// with, then where it was read, why it failed and when (RFC 3339, UTC). The
// labour-plan and qualification consumers write the same three.
func dlqHeaders(msg segmentio.Message, cause error, failedAt time.Time) []segmentio.Header {
	headers := append([]segmentio.Header{}, msg.Headers...)
	return append(headers,
		segmentio.Header{Key: "x-dlq-source-topic", Value: []byte(msg.Topic)},
		segmentio.Header{Key: "x-dlq-error", Value: []byte(cause.Error())},
		segmentio.Header{Key: "x-dlq-failed-at", Value: []byte(failedAt.UTC().Format(time.RFC3339))},
	)
}
