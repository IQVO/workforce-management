package usecases

import (
	"context"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/moverecommendation"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// DecideRecommendation lists a shift's move recommendations and records a
// supervisor's decision on one. Accepting moves nobody: the supervisor then
// makes the assignments.
type DecideRecommendation struct {
	Store      ports.MoveRecommendations
	Clock      ports.Clock
	UnitOfWork ports.UnitOfWork
}

// storable is false for text no store can hold, so it never reaches a query.
func storable(values ...string) bool {
	for _, v := range values {
		if !utf8.ValidString(v) || strings.ContainsRune(v, 0) {
			return false
		}
	}
	return true
}

// List returns every recommendation of the shift with its status now.
func (uc *DecideRecommendation) List(ctx context.Context, site shared.SiteCode, shiftId string) ([]moverecommendation.Recommendation, error) {
	if !storable(string(site), shiftId) {
		return nil, nil
	}
	all, err := uc.Store.List(ctx, site, shiftId, time.Time{})
	if err != nil {
		return nil, err
	}
	now := uc.Clock.Now()
	for i := range all {
		all[i].Status = all[i].StatusAt(now)
	}
	return all, nil
}

// Execute records decision (Accepted or Dismissed) on the recommendation id of
// that site and shift. It returns moverecommendation.ErrNotFound or ErrNotOpen.
func (uc *DecideRecommendation) Execute(ctx context.Context, site shared.SiteCode, shiftId, id string, decision moverecommendation.Status) (out moverecommendation.Recommendation, err error) {
	if !storable(string(site), shiftId, id) {
		return out, moverecommendation.ErrNotFound
	}
	err = atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		if err := uc.Store.LockSite(ctx, site); err != nil {
			return err
		}
		found, err := uc.Store.Find(ctx, id)
		if err != nil {
			return err
		}
		if found.SiteCode != site || found.ShiftId != shiftId {
			return moverecommendation.ErrNotFound
		}
		if out, err = found.Decide(decision, uc.Clock.Now()); err != nil {
			return err
		}
		return uc.Store.Save(ctx, out)
	})
	return out, err
}
