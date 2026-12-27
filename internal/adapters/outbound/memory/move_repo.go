package memory

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/moverecommendation"
	"github.com/claudioed/workforce-management/internal/domain/shared"
	"github.com/claudioed/workforce-management/internal/domain/shiftplan"
)

type projectionKey struct {
	site shared.SiteCode
	path shared.PathId
}

// MoveRepo is a thread-safe in-memory ports.MoveRecommendations (tests only).
type MoveRepo struct {
	mu          sync.Mutex
	projections map[projectionKey]moverecommendation.Projection
	recs        map[string]moverecommendation.Recommendation
}

// NewMoveRepo constructs an empty MoveRepo.
func NewMoveRepo() *MoveRepo {
	return &MoveRepo{
		projections: map[projectionKey]moverecommendation.Projection{},
		recs:        map[string]moverecommendation.Recommendation{},
	}
}

// LockSite implements ports.MoveRecommendations; tests run one at a time.
func (r *MoveRepo) LockSite(context.Context, shared.SiteCode) error { return nil }

// SaveProjection implements ports.MoveRecommendations.
func (r *MoveRepo) SaveProjection(_ context.Context, p moverecommendation.Projection) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	k := projectionKey{p.SiteCode, p.PathId}
	if stored, ok := r.projections[k]; ok && stored.Version >= p.Version {
		return false, nil
	}
	r.projections[k] = p
	return true, nil
}

// ListProjections implements ports.MoveRecommendations.
func (r *MoveRepo) ListProjections(_ context.Context, site shared.SiteCode) ([]moverecommendation.Projection, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []moverecommendation.Projection
	for _, p := range r.projections {
		if p.SiteCode == site {
			out = append(out, p)
		}
	}
	slices.SortFunc(out, func(x, y moverecommendation.Projection) int { return cmp.Compare(x.PathId, y.PathId) })
	return out, nil
}

// List implements ports.MoveRecommendations.
func (r *MoveRepo) List(_ context.Context, site shared.SiteCode, shiftId string, since time.Time) ([]moverecommendation.Recommendation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []moverecommendation.Recommendation
	for _, m := range r.recs {
		if m.SiteCode == site && m.ShiftId == shiftId && m.ExpiresAt.After(since) {
			out = append(out, m)
		}
	}
	slices.SortFunc(out, func(x, y moverecommendation.Recommendation) int {
		return cmp.Or(x.CreatedAt.Compare(y.CreatedAt), cmp.Compare(x.ID, y.ID))
	})
	return out, nil
}

// Find implements ports.MoveRecommendations.
func (r *MoveRepo) Find(_ context.Context, id string) (moverecommendation.Recommendation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	m, ok := r.recs[id]
	if !ok {
		return m, moverecommendation.ErrNotFound
	}
	return m, nil
}

// Save implements ports.MoveRecommendations.
func (r *MoveRepo) Save(_ context.Context, m moverecommendation.Recommendation) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if stored, ok := r.recs[m.ID]; ok && stored.Status != moverecommendation.Proposed {
		return ports.ErrConcurrentModification
	}
	r.recs[m.ID] = m
	return nil
}

// LatestForSite implements ports.CurrentShiftPlans.
func (r *ShiftPlanRepo) LatestForSite(ctx context.Context, buildingId string) (*shiftplan.ShiftPlan, error) {
	r.mu.RLock()
	shiftId, ok := r.latest[buildingId]
	r.mu.RUnlock()
	if !ok {
		return nil, ports.ErrNotFound
	}
	return r.FindByBuildingAndShift(ctx, buildingId, shiftId)
}

// WorkingOnPath implements ports.PathRoster.
func (r *AssignmentRepo) WorkingOnPath(ctx context.Context, site shared.SiteCode, path shared.PathId) ([]shared.AssociateId, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []shared.AssociateId
	for id, la := range r.byID {
		if active, ok := la.ActivePathId(); !ok || active.Canonical() != path || r.associates == nil {
			continue
		}
		a, err := r.associates.FindByID(ctx, id)
		if err == nil && !a.Ended() && !a.IsOnBreak() && a.SiteCode() == site {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return out, nil
}

var (
	_ ports.MoveRecommendations = (*MoveRepo)(nil)
	_ ports.CurrentShiftPlans   = (*ShiftPlanRepo)(nil)
	_ ports.PathRoster          = (*AssignmentRepo)(nil)
)
