// Package moverecommendation holds the labour move recommendation of ADR 0049
// decision 2: the local copy of warehouse-planning's path projection, the
// recommendation a supervisor accepts or dismisses, and the pure rule that
// proposes them. It deals in heads and counts only; it names nobody and moves
// nobody.
package moverecommendation

import (
	"errors"
	"fmt"
	"time"

	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// TTL is how long a recommendation stays open, and how old a projection may be
// and still be acted on.
func TTL() time.Duration { return 10 * time.Minute }

// Projection states this context acts on. Any other state is neither a donor
// nor a receiver.
const (
	StateOK     = "OK"
	StateAtRisk = "AT_RISK"
)

var (
	// ErrInvalidProjection marks a projection that breaks the producer's
	// published contract.
	ErrInvalidProjection = errors.New("invalid path projection")
	// ErrNotFound is returned for an unknown recommendation.
	ErrNotFound = errors.New("move recommendation not found")
	// ErrNotOpen is returned when a recommendation was already accepted,
	// dismissed or has expired.
	ErrNotOpen = errors.New("move recommendation is not open")
)

// Projection is one path's latest projection, as received.
type Projection struct {
	SiteCode             shared.SiteCode
	PathId               shared.PathId
	State                string
	WorkingHeads         *int
	RequiredHeads        *int
	BacklogUnits         int
	EarliestAtRiskCutoff *time.Time
	EvaluatedAt          time.Time
	// Version orders snapshots of one (site, path); only a greater one applies.
	Version int64
}

// Validate checks p against the producer's contract.
func (p Projection) Validate() error {
	if p.SiteCode.IsUnscoped() || p.PathId == "" || p.State == "" {
		return fmt.Errorf("%w: site_id, path_id and state are required", ErrInvalidProjection)
	}
	if p.Version < 1 || p.EvaluatedAt.IsZero() {
		return fmt.Errorf("%w: version and evaluated_at are required", ErrInvalidProjection)
	}
	if p.BacklogUnits < 0 || negative(p.WorkingHeads) || negative(p.RequiredHeads) {
		return fmt.Errorf("%w: counts must not be negative", ErrInvalidProjection)
	}
	return nil
}

func negative(v *int) bool { return v != nil && *v < 0 }

// Status of a recommendation.
type Status string

// The four states of a recommendation.
const (
	Proposed  Status = "PROPOSED"
	Accepted  Status = "ACCEPTED"
	Dismissed Status = "DISMISSED"
	Expired   Status = "EXPIRED"
)

// Recommendation is "move Heads people from one path to another".
type Recommendation struct {
	ID        string
	SiteCode  shared.SiteCode
	ShiftId   string
	From      shared.PathId
	To        shared.PathId
	Heads     int
	CutoffAt  time.Time
	CreatedAt time.Time
	ExpiresAt time.Time
	Status    Status
	DecidedAt *time.Time
}

// StatusAt is the status at now: an open recommendation past ExpiresAt is
// expired.
func (r Recommendation) StatusAt(now time.Time) Status {
	if r.Status == Proposed && !now.Before(r.ExpiresAt) {
		return Expired
	}
	return r.Status
}

// Decide records a supervisor's decision (Accepted or Dismissed) on an open
// recommendation. It records only: nobody is moved.
func (r Recommendation) Decide(decision Status, now time.Time) (Recommendation, error) {
	if r.StatusAt(now) != Proposed {
		return r, ErrNotOpen
	}
	r.Status, r.DecidedAt = decision, &now
	return r, nil
}
