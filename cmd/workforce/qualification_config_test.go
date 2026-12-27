package main

import (
	"io"
	"log/slog"
	"testing"
)

// QUALIFICATION_CONSUMER_GROUP is optional: unset or blank leaves the consumer
// off and never fails the boot; a set value is trimmed and starts it.
func TestLoadBootConfigQualificationGroupIsOptional(t *testing.T) {
	for _, tc := range []struct{ name, value, want string }{
		{"unset", "", ""},
		{"blank", "   ", ""},
		{"set", "workforce-management-qualifications", "workforce-management-qualifications"},
		{"padded", "  g-q \n", "g-q"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setBootEnv(t)
			t.Setenv("QUALIFICATION_CONSUMER_GROUP", tc.value)
			cfg, err := loadBootConfig()
			if err != nil || cfg.qualificationGroup != tc.want {
				t.Fatalf("group = %q, err %v; want %q and no error", cfg.qualificationGroup, err, tc.want)
			}
		})
	}
}

// With no group the consumer is not built and the stop function is safe to call.
func TestStartQualificationConsumerIsOffWithoutAGroup(t *testing.T) {
	consumer, cancel := startQualificationConsumer(bootConfig{}, nil, nil, nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if consumer != nil || cancel == nil {
		t.Fatalf("consumer %v, cancel nil %v; want no consumer and a no-op cancel", consumer, cancel == nil)
	}
	cancel()
	consumerStopper(func() {}, nil, func() {}, nil, func() {}, nil, cancel, consumer, func() {}, nil)()
}
