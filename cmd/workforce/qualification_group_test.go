package main

import (
	"io"
	"log/slog"
	"testing"
)

// The consumer joins QUALIFICATION_CONSUMER_GROUP and no other group: a value
// taken from the labour-plan group would pair two consumers' offsets and
// rebalances. The two groups are different on purpose.
func TestStartQualificationConsumerJoinsTheQualificationGroup(t *testing.T) {
	cfg := bootConfig{brokers: []string{"127.0.0.1:1"}, qualificationGroup: "g-qualifications", labourPlanGroup: "g-labour-plans"}
	consumer, cancel := startQualificationConsumer(cfg, nil, nil, nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer cancel()
	if consumer == nil {
		t.Fatal("no consumer with QUALIFICATION_CONSUMER_GROUP set")
	}
	defer func() { _ = consumer.Close() }()
	if got := consumer.Group(); got != "g-qualifications" {
		t.Fatalf("the consumer joins group %q, want QUALIFICATION_CONSUMER_GROUP (g-qualifications)", got)
	}
}

// Shutdown cancels every consumer, the qualification one included, before it
// closes them (ADR 0022 step 4): a consumer left running would keep applying
// into a pool that is about to close.
func TestConsumerStopperCancelsEveryConsumerIncludingQualification(t *testing.T) {
	var catalogue, rate, labour, qualification int
	consumerStopper(func() { catalogue++ }, nil, func() { rate++ }, nil, func() { labour++ }, nil, func() { qualification++ }, nil, func() {}, nil)()
	if catalogue != 1 || rate != 1 || labour != 1 || qualification != 1 {
		t.Fatalf("cancels catalogue=%d rate=%d labour=%d qualification=%d, want 1 each", catalogue, rate, labour, qualification)
	}
}
