package usecases

import (
	"context"
	"errors"
	"time"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/assignment"
	"github.com/claudioed/workforce-management/internal/domain/associate"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// EndAssociateShift closes an associate's shift, ending any active
// assignment first.
type EndAssociateShift struct {
	Associates  ports.AssociateRepo
	Assignments ports.AssignmentRepo
	Events      ports.EventPublisher
	Clock       ports.Clock
	// MaxHoursPerShift is the FALLBACK hours cap (the MAX_HOURS_PER_SHIFT
	// environment limit): it applies when WorkRules holds no policy for the
	// associate's site, and to an associate with no site (ADR 0051).
	MaxHoursPerShift float64
	// WorkRules resolves the cap from the site's work-rule policy copy first
	// (ADR 0051). Optional: nil keeps MaxHoursPerShift as the only source.
	WorkRules *WorkRuleCap
	// UnitOfWork brackets both Saves and the Publish atomically (ADR 0016);
	// nil = none.
	UnitOfWork ports.UnitOfWork
}

// Execute ends associateId's shift.
func (uc *EndAssociateShift) Execute(ctx context.Context, associateId shared.AssociateId) error {
	shift, err := uc.Associates.FindByID(ctx, associateId)
	if err != nil {
		return err
	}

	now := uc.Clock.Now()

	la, err := uc.Assignments.FindByAssociateID(ctx, associateId)
	if err != nil && !errors.Is(err, ports.ErrNotFound) {
		return err
	}
	assignmentChanged, err := uc.closeActive(ctx, shift, la, now)
	if err != nil {
		return err
	}

	shift.EndShift(now)
	return atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		if assignmentChanged {
			if err := uc.Assignments.Save(ctx, la); err != nil {
				return err
			}
		}
		if err := uc.Associates.Save(ctx, shift); err != nil {
			return err
		}
		return uc.Events.Publish(ctx, shift.PullEvents()...)
	})
}

// closeActive ends the active assignment of la, when it has one, and logs the
// closed interval against the cap of the associate's site (the work-rule policy
// when held, else MaxHoursPerShift, ADR 0051). It reports whether la changed.
func (uc *EndAssociateShift) closeActive(ctx context.Context, shift *associate.AssociateShift, la *assignment.LaborAssignment, now time.Time) (bool, error) {
	if la == nil {
		return false, nil
	}
	closed, ok := la.EndActive(now)
	if !ok {
		return false, nil
	}
	limit, err := uc.WorkRules.Hours(ctx, shift.SiteCode(), uc.MaxHoursPerShift)
	if err != nil {
		return false, err
	}
	if err := shift.LogHours(closed.Hours(now), limit); err != nil {
		return false, err
	}
	return true, nil
}
