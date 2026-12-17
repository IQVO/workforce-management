//go:build integration

package laborperformancecache

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
)

// TestNewConsumerForTopic_MissingTopicFailsBeforeAnyGroupJoin pins why this
// replay consumer is NOT a topicWait site (ADR-0045): kafkago.NewReader is only
// reached after newTargetOffsets read the topic's partitions, so a topic that
// does not exist yet (broker with auto.create.topics.enable=false) makes
// NewConsumerForTopic fail closed -- before any reader exists, hence before
// any group join -- and the composition root's boot retry constructs it again.
// Once the topic exists the same call succeeds.
func TestNewConsumerForTopic_MissingTopicFailsBeforeAnyGroupJoin(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	container, err := tckafka.Run(ctx, "confluentinc/confluent-local:7.6.1",
		tckafka.WithClusterID("workforce-laborperformancecache-missing-itest"),
		testcontainers.WithEnv(map[string]string{"KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false"}),
	)
	if err != nil {
		t.Fatalf("start Kafka container: %v", err)
	}
	defer func() {
		if err := testcontainers.TerminateContainer(container); err != nil {
			t.Errorf("terminate Kafka container: %v", err)
		}
	}()
	brokers, err := container.Brokers(ctx)
	if err != nil {
		t.Fatalf("Kafka brokers: %v", err)
	}

	topic := fmt.Sprintf("workforce-laborperformancecache-missing-itest-%d", time.Now().UnixNano())
	c, err := NewConsumerForTopic(ctx, brokers, topic, nil)
	if err == nil {
		_ = c.Close()
		t.Fatal("NewConsumerForTopic on a missing topic succeeded: a reader (and its group join) was built before the topic existed")
	}
	if !strings.Contains(err.Error(), "read partitions") {
		t.Fatalf("error = %v, want the partition read to be what fails", err)
	}

	createTopicAndWaitForLeader(t, ctx, brokers, topic)
	c, err = NewConsumerForTopic(ctx, brokers, topic, nil)
	if err != nil {
		t.Fatalf("NewConsumerForTopic once the topic exists: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}
