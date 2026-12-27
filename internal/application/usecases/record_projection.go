package usecases

import (
	"context"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/moverecommendation"
)

// RecordProjection applies one PathProjectionUpdated to the local copy and, when
// it changed it, re-runs the recommendation rule for the site (ADR 0049). The
// claim on the CloudEvents id, the copy and the recommendations commit in one
// unit of work.
type RecordProjection struct {
	Store     ports.MoveRecommendations
	Processed ports.ProcessedEvents
	Recommend *RecommendMoves
	// UnitOfWork nil runs the calls back to back (in-memory configuration).
	UnitOfWork ports.UnitOfWork
}

// Execute applies p. applied is false for a duplicate id and for an equal or
// older version.
func (uc *RecordProjection) Execute(ctx context.Context, eventId string, p moverecommendation.Projection) (applied bool, err error) {
	if err := p.Validate(); err != nil {
		return false, err
	}
	p.PathId = p.PathId.Canonical()
	err = atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		isNew, err := uc.Processed.MarkProcessed(ctx, eventId)
		if err != nil || !isNew {
			return err
		}
		if err := uc.Store.LockSite(ctx, p.SiteCode); err != nil {
			return err
		}
		applied, err = uc.Store.SaveProjection(ctx, p)
		if err != nil || !applied {
			return err
		}
		return uc.Recommend.Execute(ctx, p.SiteCode)
	})
	if err != nil {
		return false, err
	}
	return applied, nil
}
