// Package schedule is the time-driven inbound adapter: it calls a use case on
// a fixed interval (ADR 0049).
package schedule

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"github.com/claudioed/workforce-management/internal/adapters/decodeerr"
)

// oneLine strips CR and LF so an error's text cannot forge a log line.
var oneLine = strings.NewReplacer("\r", "", "\n", "")

// Run calls pass every interval until ctx is cancelled. A failed pass is
// logged and the next tick tries again. interval must be positive.
func Run(ctx context.Context, logger *slog.Logger, name string, interval time.Duration, pass func(context.Context) error) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if err := pass(ctx); err != nil && ctx.Err() == nil {
			logger.ErrorContext(ctx, "scheduled pass failed", "schedule", name,
				"error", oneLine.Replace(decodeerr.Describe(err)))
		}
	}
}
