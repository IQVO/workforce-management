package composition

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
)

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestRunConsumerExitsWhenTheLoopDiesWhileTheContextIsLive(t *testing.T) {
	code := -1
	runConsumer(context.Background(), quiet(), "labour-plan", func(context.Context) error { return errors.New("no such host") }, func(c int) { code = c })
	if code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
}

func TestRunConsumerDoesNotExitOnACleanStop(t *testing.T) {
	exited := false
	runConsumer(context.Background(), quiet(), "labour-plan", func(context.Context) error { return nil }, func(int) { exited = true })
	if exited {
		t.Fatal("a nil return is a requested stop and must not exit the process")
	}
}

func TestRunConsumerDoesNotExitDuringShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	exited := false
	runConsumer(ctx, quiet(), "labour-plan", func(context.Context) error { cancel(); return errors.New("reader closed") }, func(int) { exited = true })
	if exited {
		t.Fatal("an error after the context was cancelled is shutdown noise and must not exit")
	}
}
