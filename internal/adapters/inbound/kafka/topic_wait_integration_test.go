//go:build integration

package kafka_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"

	inboundkafka "github.com/claudioed/workforce-management/internal/adapters/inbound/kafka"
	"github.com/claudioed/workforce-management/internal/application/usecases"
	"github.com/claudioed/workforce-management/internal/domain/labourplan"
)

// A consumer group that joins while its topic does not exist yet must pick
// the topic up once it appears, without a restart (ADR-0045). Both group
// consumers of this service (the analytics consumer and the labour-plan
// consumer) start BEFORE their topics exist; the topics and one valid event
// each appear afterwards; each consumer must process its event.
//
// The broker here has topic auto-creation DISABLED and the group coordinator
// is bootstrapped BEFORE the consumers start. Both matter:
//
//   - On an auto-creating broker the consumer's own offset/metadata round
//     trips create the topic, so the missing-topic window never exists.
//   - On a fresh cluster the FIRST group join fails for several seconds with
//     "Group Coordinator Not Available" while the internal offsets topic
//     bootstraps; a topic appearing inside that window beats the first
//     SUCCESSFUL join and masks the defect. Bootstrapping the coordinator
//     with a throwaway group makes the consumer's join succeed immediately,
//     while its topic is still missing: kafka-go's leader then assigns no
//     partitions and, with WatchPartitionChanges off, nothing rebalances when
//     the topic comes into being.

// labourCopyFake is a thread-safe in-memory ports.LabourRequirements that
// records the requirements the labour-plan consumer saved.
type labourCopyFake struct {
	mu    sync.Mutex
	saved []labourplan.Requirement
}

func (f *labourCopyFake) Find(context.Context, labourplan.Key) (labourplan.Requirement, bool, error) {
	return labourplan.Requirement{}, false, nil
}

func (f *labourCopyFake) Save(_ context.Context, r labourplan.Requirement) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.saved = append(f.saved, r)
	return nil
}

func (f *labourCopyFake) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.saved)
}

// startBrokerNoAutoCreate starts a broker private to this test with
// auto.create.topics.enable=false.
func startBrokerNoAutoCreate(ctx context.Context, t *testing.T) []string {
	t.Helper()
	container, err := tckafka.Run(ctx, "confluentinc/confluent-local:7.6.1",
		tckafka.WithClusterID(fmt.Sprintf("workforce-topic-wait-itest-%d", time.Now().UnixNano())),
		testcontainers.WithEnv(map[string]string{"KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false"}),
	)
	if err != nil {
		t.Fatalf("start Kafka container: %v", err)
	}
	t.Cleanup(func() {
		if err := testcontainers.TerminateContainer(container); err != nil {
			t.Errorf("terminate Kafka container: %v", err)
		}
	})
	brokers, err := container.Brokers(ctx)
	if err != nil {
		t.Fatalf("resolve Kafka brokers: %v", err)
	}
	return brokers
}

// bootstrapGroupCoordinator joins a throwaway group on a throwaway topic and
// commits one offset, so the cluster's group coordinator is fully up before
// the consumers under test start (see the file comment).
func bootstrapGroupCoordinator(ctx context.Context, t *testing.T, brokers []string) {
	t.Helper()
	topic := fmt.Sprintf("bootstrap.itest-%d", time.Now().UnixNano())
	createAnalyticsTopic(t, ctx, brokers, topic)
	publishOne(ctx, t, brokers, topic, []byte("bootstrap"))
	r := kafkago.NewReader(kafkago.ReaderConfig{Brokers: brokers, Topic: topic, GroupID: topic + "-group", StartOffset: kafkago.FirstOffset})
	defer func() { _ = r.Close() }()
	m, err := r.FetchMessage(ctx)
	if err != nil {
		t.Fatalf("bootstrap reader: %v", err)
	}
	if err := r.CommitMessages(ctx, m); err != nil {
		t.Fatalf("bootstrap commit: %v", err)
	}
}

func publishOne(ctx context.Context, t *testing.T, brokers []string, topic string, value []byte) {
	t.Helper()
	w := &kafkago.Writer{RequiredAcks: kafkago.RequireOne, Addr: kafkago.TCP(brokers...), Topic: topic}
	defer func() { _ = w.Close() }()
	var err error
	for attempt := 0; attempt < 20; attempt++ {
		if err = w.WriteMessages(ctx, kafkago.Message{Key: []byte("k"), Value: value}); err == nil {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("publish to %s: %v", topic, err)
}

// runUntilCleanup runs run in a goroutine and, on test cleanup, cancels it,
// requires a clean stop and closes the consumer.
func runUntilCleanup(ctx context.Context, t *testing.T, name string, run func(context.Context) error, closeFn func() error) {
	t.Helper()
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- run(runCtx) }()
	t.Cleanup(func() {
		stop()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("%s: Run after cancellation = %v, want nil (clean stop)", name, err)
			}
		case <-time.After(15 * time.Second):
			t.Errorf("%s did not stop after cancellation", name)
		}
		_ = closeFn()
	})
}

// waitFor polls cond until it holds or 60 s pass.
func waitFor(cond func() bool) bool {
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(200 * time.Millisecond)
	}
	return cond()
}

// TestConsumersPickUpTopicsCreatedAfterStart is the red-first evidence for the
// topic-existence wait (ADR-0045): on a fresh cluster the analytics topic and
// warehouse-planning's topic do not exist yet, and kafka-go's reader joined
// against the missing topic and stayed silent.
func TestConsumersPickUpTopicsCreatedAfterStart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	brokers := startBrokerNoAutoCreate(ctx, t)
	bootstrapGroupCoordinator(ctx, t, brokers)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	// No topic is created here on purpose: neither may exist when its
	// consumer starts.
	analyticsTopic := fmt.Sprintf("workforce.late.analytics-%d", time.Now().UnixNano())
	labourTopic := fmt.Sprintf("workforce.late.labour-plan-%d", time.Now().UnixNano())

	proj := &recordingProjection{}
	analytics := inboundkafka.NewAnalyticsConsumer(brokers, analyticsTopic, analyticsTopic+"-group", proj, newFakeProcessedEvents(), logger)
	runUntilCleanup(ctx, t, "analytics consumer", analytics.Run, analytics.Close)

	copyFake := &labourCopyFake{}
	record := &usecases.RecordLabourRequirement{Requirements: copyFake, Processed: newFakeProcessedEvents()}
	labour := inboundkafka.NewLabourPlanConsumer(brokers, labourTopic, labourTopic+"-group", record, logger)
	runUntilCleanup(ctx, t, "labour plan consumer", labour.Run, labour.Close)

	// Leave the consumers alone against the missing topics: the group join
	// succeeds (the coordinator is up) and assigns nothing.
	time.Sleep(3 * time.Second)

	createAnalyticsTopic(t, ctx, brokers, analyticsTopic)
	publishOne(ctx, t, brokers, analyticsTopic, laborAssignedEventJSON(t, "evt-late-1", "PICK"))
	createAnalyticsTopic(t, ctx, brokers, labourTopic)
	plan, err := os.ReadFile("testdata/labour-plan-committed.example.json")
	if err != nil {
		t.Fatalf("read labour plan fixture: %v", err)
	}
	publishOne(ctx, t, brokers, labourTopic, plan)

	if !waitFor(func() bool { return len(proj.appliedPathIds()) == 1 }) {
		t.Error("the analytics consumer picked the topic up after it appeared: not reached within 60s")
	}
	if !waitFor(func() bool { return copyFake.count() == 1 }) {
		t.Error("the labour plan consumer picked the topic up after it appeared: not reached within 60s")
	}
}
