package main

import (
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/workforce-management/internal/adapters/outbound/clock"
	outboundkafka "github.com/claudioed/workforce-management/internal/adapters/outbound/kafka"
	"github.com/claudioed/workforce-management/internal/adapters/outbound/postgres"
	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/application/usecases"
)

// wireMoveRecommendations builds the two use cases of ADR 0049 decision 2, both
// nil unless MOVE_RECOMMENDATIONS_ENABLED is true. The recommender reports the
// qualification source to the observer AssignLabor uses (ADR 0047).
func wireMoveRecommendations(cfg bootConfig, pool *pgxpool.Pool, repos *workforceRepos, catalogue ports.PathCatalogue, observer ports.QualificationObserver) (*usecases.RecordProjection, *usecases.DecideRecommendation) {
	if !cfg.moveRecommendations {
		return nil, nil
	}
	store := postgres.NewMoveRepo(pool)
	sysClock := clock.System{}
	record := &usecases.RecordProjection{
		Store:     store,
		Processed: postgres.NewLabourPlanConsumedEvents(pool),
		Recommend: &usecases.RecommendMoves{
			Store: store, Plans: repos.shiftPlans, Roster: repos.assignments, Associates: repos.associates,
			Qualifications: repos.qualifications, QualificationObserver: observer, Catalogue: catalogue, Events: repos.publisher,
			Clock: sysClock, NewID: outboundkafka.NewEventID,
		},
		UnitOfWork: repos.uow,
	}
	return record, &usecases.DecideRecommendation{Store: store, Clock: sysClock, UnitOfWork: repos.uow}
}
