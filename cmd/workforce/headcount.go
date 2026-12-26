package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/workforce-management/internal/adapters/inbound/schedule"
	"github.com/claudioed/workforce-management/internal/adapters/outbound/clock"
	"github.com/claudioed/workforce-management/internal/adapters/outbound/postgres"
	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/application/usecases"
)

// startBackgroundJobs starts the housekeeping sweeper and the head count
// sampler and returns one idempotent stop for both.
func startBackgroundJobs(pool *pgxpool.Pool, publisher ports.EventPublisher, uow ports.UnitOfWork, logger *slog.Logger) func() {
	stopSweeper := startSweeper(pool, housekeepingSettingsFromEnv(logger), logger)
	stopSampler := startHeadcountSampler(pool, publisher, uow, logger)
	return func() {
		stopSampler()
		stopSweeper()
	}
}

// startHeadcountSampler starts the head count sampler of ADR 0049 when
// PATH_HEADCOUNT_INTERVAL is positive (default 0 = off) and returns an
// idempotent stop that waits, bounded by shutdownTimeout, for the pass in
// flight. Only this API binary samples.
func startHeadcountSampler(pool *pgxpool.Pool, publisher ports.EventPublisher, uow ports.UnitOfWork, logger *slog.Logger) func() {
	interval := envDurationAllowZero(logger, "PATH_HEADCOUNT_INTERVAL", 0)
	if interval <= 0 {
		logger.Info("path head count sampler disabled (PATH_HEADCOUNT_INTERVAL=0)")
		return func() {}
	}
	sample := &usecases.SamplePathHeadcount{
		Headcounts: postgres.NewHeadcountRepo(pool),
		Events:     publisher,
		Clock:      clock.System{},
		UnitOfWork: uow,
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		schedule.Run(ctx, logger, "path-headcount", interval, sample.Execute)
	}()
	logger.Info("path head count sampler started", "interval", interval)
	return func() {
		cancel()
		select {
		case <-done:
		case <-time.After(shutdownTimeout):
			logger.Warn("path head count sampler did not stop before the shutdown deadline")
		}
	}
}
