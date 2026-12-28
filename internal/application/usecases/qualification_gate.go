package usecases

import (
	"context"
	"time"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/associate"
	"github.com/claudioed/workforce-management/internal/domain/qualification"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// The sides of the strangler union that can decide the gate (ADR 0047).
const (
	// GateSourceLegacy: the associate's own certification list held the string
	// and the local copy did not qualify them.
	GateSourceLegacy = "legacy"
	// GateSourceCopy: the local copy of the qualification events qualifies the
	// associate, whatever the legacy list holds.
	GateSourceCopy = "copy"
	// GateSourceNone: neither did, and the associate is not qualified.
	GateSourceNone = "none"
)

// qualificationGate is the union of the legacy list and the local copy, with
// the observer that names the deciding side. Both fields are optional: a nil
// copy leaves the legacy list alone, a nil observer reports nothing.
type qualificationGate struct {
	copy     ports.QualificationCopy
	observer ports.QualificationObserver
}

// holds is the gate of AssignLabor and of RecommendMoves, so both ask and
// report in the same way: the union of the legacy
// certification list (today's behaviour, unchanged) and the local copy of
// workforce-scheduling's qualifications, judged on the UTC day of now. The
// copy is asked FIRST so the source that decides names what the associate holds
// there: "copy" when the copy qualifies (even if the legacy list does too),
// "legacy" only when the legacy list alone does. A legacy-only decision is
// therefore the measure of what the strangler still has to move (ADR 0047).
// A failed copy read never changes a decision the legacy list already makes; it
// is an error only when nothing else qualifies the associate, never a silent
// refusal or grant.
func (g qualificationGate) holds(ctx context.Context, shift *associate.AssociateShift, required shared.Certification, now time.Time) (bool, error) {
	legacy := shift.HasCertification(required)
	var decision qualification.Decision
	if g.copy != nil {
		held, err := g.copy.ListByAssociate(ctx, shift.AssociateId())
		if err != nil && !legacy {
			return false, err
		}
		if err != nil && g.observer != nil {
			// The legacy list qualifies the associate, so the decision stands;
			// only this report tells that the copy cannot be read.
			g.observer.CopyReadFailed(ctx, shift.AssociateId(), err)
		}
		decision = qualification.Evaluate(held, string(required), qualification.DayOf(now))
	}
	if !decision.Qualifies && len(decision.CaseVariants) > 0 && g.observer != nil {
		g.observer.CaseMismatch(ctx, shift.AssociateId(), string(required), decision.CaseVariants)
	}
	source := GateSourceNone
	if decision.Qualifies {
		source = GateSourceCopy
	} else if legacy {
		source = GateSourceLegacy
	}
	if g.observer != nil {
		g.observer.GateSource(ctx, source)
	}
	return source != GateSourceNone, nil
}
