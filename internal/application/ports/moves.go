package ports

import (
	"context"
	"time"

	"github.com/claudioed/workforce-management/internal/domain/moverecommendation"
	"github.com/claudioed/workforce-management/internal/domain/shared"
	"github.com/claudioed/workforce-management/internal/domain/shiftplan"
)

// MoveRecommendations stores the projection copy and the recommendations of
// ADR 0049 decision 2. Every call joins the UnitOfWork bound to ctx.
type MoveRecommendations interface {
	// LockSite serialises changes to one site until the unit of work ends.
	LockSite(ctx context.Context, site shared.SiteCode) error
	// SaveProjection stores p when its version is greater than the stored one
	// and reports whether it did.
	SaveProjection(ctx context.Context, p moverecommendation.Projection) (bool, error)
	ListProjections(ctx context.Context, site shared.SiteCode) ([]moverecommendation.Projection, error)
	// List returns the shift's recommendations that expire after since.
	List(ctx context.Context, site shared.SiteCode, shiftId string, since time.Time) ([]moverecommendation.Recommendation, error)
	// Find returns moverecommendation.ErrNotFound for an unknown id.
	Find(ctx context.Context, id string) (moverecommendation.Recommendation, error)
	// Save inserts r, or changes a stored PROPOSED one; a row already decided
	// or expired yields ErrConcurrentModification.
	Save(ctx context.Context, r moverecommendation.Recommendation) error
}

// CurrentShiftPlans finds the plan a site is working to.
type CurrentShiftPlans interface {
	// LatestForSite returns the most recently committed plan, or ErrNotFound.
	LatestForSite(ctx context.Context, buildingId string) (*shiftplan.ShiftPlan, error)
}

// PathRoster lists who is working one path now.
type PathRoster interface {
	// WorkingOnPath returns the associates with a not-ended shift at site, not
	// on break, whose active assignment has the canonical path id path.
	WorkingOnPath(ctx context.Context, site shared.SiteCode, path shared.PathId) ([]shared.AssociateId, error)
}
