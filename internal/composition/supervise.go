package composition

import (
	"context"
	"log/slog"
	"os"

	"github.com/claudioed/workforce-management/internal/adapters/decodeerr"
)

// RunConsumer runs a Kafka consumer loop and ends the process when the loop
// dies on its own.
//
// Every consumer here (process-path catalogue, labor-performance rate cache,
// labour plan) returns nil when its context is cancelled (a requested stop)
// and an error only when the loop is fatal (the reader failed, or a commit or
// dead-letter write did). Left alone, that error was only logged: the
// goroutine ended, the pod stayed Running and Ready, and the local copy
// silently stopped updating. On 2026-12-05 a DNS blip stopped all three
// consumers; for hours every plan proposal answered labour-plan-not-found
// while nothing restarted the pod.
//
// A fatal stop with ctx still live is therefore logged and followed by
// exit(1), so Kubernetes restarts the pod and the consumer replays from its
// committed offsets (the same rule as cmd/workforce-projector). A stop with
// ctx cancelled is a shutdown and exits nothing.
func RunConsumer(ctx context.Context, logger *slog.Logger, name string, run func(context.Context) error) {
	runConsumer(ctx, logger, name, run, os.Exit)
}

func runConsumer(ctx context.Context, logger *slog.Logger, name string, run func(context.Context) error, exit func(int)) {
	err := run(ctx)
	if err == nil || ctx.Err() != nil {
		return
	}
	logger.Error(name+" consumer stopped; exiting so the pod restarts", "error", decodeerr.Describe(err))
	exit(1)
}
