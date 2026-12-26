package memory

import (
	"context"
	"sync"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

type headcountKey struct {
	site shared.SiteCode
	path shared.PathId
}

// HeadcountRepo is a thread-safe in-memory ports.PathHeadcounts, counting over
// the linked assignment and associate repositories (tests only).
type HeadcountRepo struct {
	assignments *AssignmentRepo
	associates  *AssociateRepo

	mu       sync.Mutex
	last     map[headcountKey]shared.PathHeadcount
	versions map[headcountKey]int64
}

// NewHeadcountRepo constructs a HeadcountRepo over the two repositories.
func NewHeadcountRepo(assignments *AssignmentRepo, associates *AssociateRepo) *HeadcountRepo {
	return &HeadcountRepo{
		assignments: assignments,
		associates:  associates,
		last:        map[headcountKey]shared.PathHeadcount{},
		versions:    map[headcountKey]int64{},
	}
}

// LockSampling implements ports.PathHeadcounts; tests sample one at a time.
func (r *HeadcountRepo) LockSampling(context.Context) error { return nil }

// CountByPath implements ports.PathHeadcounts.
func (r *HeadcountRepo) CountByPath(ctx context.Context) ([]shared.PathHeadcount, error) {
	r.assignments.mu.RLock()
	defer r.assignments.mu.RUnlock()
	var out []shared.PathHeadcount
	for id, la := range r.assignments.byID {
		path, active := la.ActivePathId()
		if !active {
			continue
		}
		a, err := r.associates.FindByID(ctx, id)
		if err != nil || a.Ended() || a.SiteCode().IsUnscoped() {
			continue
		}
		h := shared.PathHeadcount{SiteCode: a.SiteCode(), PathId: path, Working: 1}
		if a.IsOnBreak() {
			h.Working, h.OnBreak = 0, 1
		}
		out = append(out, h)
	}
	return out, nil
}

// LastSampled implements ports.PathHeadcounts.
func (r *HeadcountRepo) LastSampled(context.Context) ([]shared.PathHeadcount, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []shared.PathHeadcount
	for _, h := range r.last {
		if h.Working > 0 || h.OnBreak > 0 {
			out = append(out, h)
		}
	}
	return out, nil
}

// RecordSample implements ports.PathHeadcounts.
func (r *HeadcountRepo) RecordSample(_ context.Context, h shared.PathHeadcount) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	k := headcountKey{h.SiteCode, h.PathId}
	r.last[k] = h
	r.versions[k]++
	return r.versions[k], nil
}

// Compile-time assertion that HeadcountRepo satisfies the port.
var _ ports.PathHeadcounts = (*HeadcountRepo)(nil)
