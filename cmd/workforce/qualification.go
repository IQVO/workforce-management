package main

import (
	"context"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	inboundkafka "github.com/claudioed/workforce-management/internal/adapters/inbound/kafka"
	"github.com/claudioed/workforce-management/internal/adapters/outbound/postgres"
	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/application/usecases"
	"github.com/claudioed/workforce-management/internal/composition"
)

// wireQualifications builds the observer the gate, the move recommender and the
// consumer share and starts the consumer (nil, with a no-op cancel, while its
// group is unset).
func wireQualifications(cfg bootConfig, pool *pgxpool.Pool, repos *workforceRepos, logger *slog.Logger) (ports.QualificationObserver, *inboundkafka.QualificationConsumer, context.CancelFunc) {
	observer := newQualificationObserver(logger)
	consumer, cancel := startQualificationConsumer(cfg, pool, repos.qualifications, repos.uow, observer, logger)
	return observer, consumer, cancel
}

// newQualificationRecorder is the use case the consumer applies each message
// with: the copy, the claim store and the unit of work that brackets both, so a
// failed save releases the claim and the redelivery is applied again.
func newQualificationRecorder(qualifications ports.QualificationCopy, processed ports.ProcessedEvents, uow ports.UnitOfWork) *usecases.RecordQualification {
	return &usecases.RecordQualification{Qualifications: qualifications, Processed: processed, UnitOfWork: uow}
}

// startQualificationConsumer builds and starts the qualification consumer of
// ADR 0047: it keeps associate_qualifications, the local copy of
// workforce-scheduling's QualificationGranted and QualificationRevoked, on the
// stable group QUALIFICATION_CONSUMER_GROUP. Unlike the labour-plan consumer it
// is OFF until that variable is set (nothing is deployed on the producer's side
// yet, and an image must not fail to boot for a topic that does not exist): it
// returns a nil consumer and a no-op cancel. Only this API binary starts it:
// cmd/mcp and cmd/a2a read the copy and never consume. The claim on the
// CloudEvents id and the save share one unit of work. The returned cancel
// stops its Run goroutine; the step-4 shutdown action (consumerStopper) cancels
// it and closes the consumer.
func startQualificationConsumer(cfg bootConfig, pool *pgxpool.Pool, qualifications ports.QualificationCopy, uow ports.UnitOfWork, observer ports.QualificationObserver, logger *slog.Logger) (*inboundkafka.QualificationConsumer, context.CancelFunc) {
	if cfg.qualificationGroup == "" {
		logger.Info("qualification consumer disabled: QUALIFICATION_CONSUMER_GROUP is not set", "topic", inboundkafka.QualificationTopic)
		return nil, func() {}
	}
	ctx, cancel := context.WithCancel(context.Background())
	record := newQualificationRecorder(qualifications, postgres.NewQualificationConsumedEvents(pool), uow)
	consumer := inboundkafka.NewQualificationConsumer(cfg.brokers, inboundkafka.QualificationTopic, cfg.qualificationGroup, record, observer, logger)
	go func() {
		logger.Info("qualification consumer running", "topic", inboundkafka.QualificationTopic, "group", cfg.qualificationGroup)
		composition.RunConsumer(ctx, logger, "qualification", consumer.Run)
	}()
	return consumer, cancel
}
