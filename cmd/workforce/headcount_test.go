package main

import (
	"log/slog"
	"testing"
)

// Legacy: unset, "0" or an invalid PATH_HEADCOUNT_INTERVAL starts no sampler,
// so nothing touches the pool or the publisher (ADR 0049).
func TestStartHeadcountSampler_OffByDefault(t *testing.T) {
	for _, value := range []string{"", "0", "nonsense"} {
		t.Setenv("PATH_HEADCOUNT_INTERVAL", value)
		stop := startHeadcountSampler(nil, nil, nil, slog.New(slog.DiscardHandler))
		stop()
		stop()
	}
}

func TestStartHeadcountSampler_StopsCleanly(t *testing.T) {
	t.Setenv("PATH_HEADCOUNT_INTERVAL", "1h")
	stop := startHeadcountSampler(nil, nil, nil, slog.New(slog.DiscardHandler))
	stop()
	stop()
}
