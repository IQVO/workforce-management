package schedule

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestRun_RepeatsAfterAFailureAndStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var logs bytes.Buffer
	calls := 0

	Run(ctx, slog.New(slog.NewTextHandler(&logs, nil)), "sample", time.Millisecond, func(context.Context) error {
		calls++
		if calls == 2 {
			cancel()
			return nil
		}
		return errors.New("boom\nforged")
	})

	if calls != 2 {
		t.Fatalf("passes = %d, want 2", calls)
	}
	if !strings.Contains(logs.String(), "boomforged") {
		t.Fatalf("the failure must be logged on one line, got %q", logs.String())
	}
}
