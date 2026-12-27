package memory

import (
	"context"
	"sync"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/shared"
	"github.com/claudioed/workforce-management/internal/domain/workrule"
)

// WorkRulePolicyRepo is a thread-safe in-memory ports.WorkRulePolicyCopy (the
// local copy of workforce-scheduling's WorkRulePolicyChanged, ADR 0051). Save
// applies the same version guard as the Postgres store, and sites are compared
// byte for byte like its "C"-collated column.
type WorkRulePolicyRepo struct {
	mu   sync.RWMutex
	rows map[shared.SiteCode]workrule.Policy
}

// NewWorkRulePolicyRepo constructs an empty WorkRulePolicyRepo.
func NewWorkRulePolicyRepo() *WorkRulePolicyRepo {
	return &WorkRulePolicyRepo{rows: make(map[shared.SiteCode]workrule.Policy)}
}

// Find returns the stored row of site, or found=false.
func (r *WorkRulePolicyRepo) Find(_ context.Context, site shared.SiteCode) (workrule.Policy, bool, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	p, ok := r.rows[site]
	return p, ok, nil
}

// Save stores p unless a row with an equal or greater version is stored, and
// reports whether it did.
func (r *WorkRulePolicyRepo) Save(_ context.Context, p workrule.Policy) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	stored, ok := r.rows[p.Site]
	if !p.Supersedes(stored, ok) {
		return false, nil
	}
	r.rows[p.Site] = p
	return true, nil
}

var _ ports.WorkRulePolicyCopy = (*WorkRulePolicyRepo)(nil)
