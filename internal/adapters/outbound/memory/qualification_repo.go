package memory

import (
	"context"
	"sync"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/qualification"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// QualificationRepo is a thread-safe in-memory ports.QualificationCopy (the
// local copy of workforce-scheduling's qualification events, ADR 0047). Save
// applies the same version guard as the Postgres store, and keys are compared
// byte for byte like its "C"-collated columns.
type QualificationRepo struct {
	mu   sync.RWMutex
	rows map[qualification.Key]qualification.Record
}

// NewQualificationRepo constructs an empty QualificationRepo.
func NewQualificationRepo() *QualificationRepo {
	return &QualificationRepo{rows: make(map[qualification.Key]qualification.Record)}
}

// Find returns the stored row for key, or found=false.
func (r *QualificationRepo) Find(_ context.Context, key qualification.Key) (qualification.Record, bool, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	rec, ok := r.rows[key]
	return rec, ok, nil
}

// Save stores rec unless a row with an equal or greater version is stored, and
// reports whether it did.
func (r *QualificationRepo) Save(_ context.Context, rec qualification.Record) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	stored, ok := r.rows[rec.Key]
	if !rec.Supersedes(stored, ok) {
		return false, nil
	}
	r.rows[rec.Key] = rec
	return true, nil
}

// ListByAssociate returns every row held for the associate.
func (r *QualificationRepo) ListByAssociate(_ context.Context, associateId shared.AssociateId) ([]qualification.Record, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := []qualification.Record{}
	for key, rec := range r.rows {
		if key.AssociateId == associateId {
			out = append(out, rec)
		}
	}
	return out, nil
}

var _ ports.QualificationCopy = (*QualificationRepo)(nil)
