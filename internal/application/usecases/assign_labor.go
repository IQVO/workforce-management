package usecases

import (
	"context"
	"errors"
	"time"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/assignment"
	"github.com/claudioed/workforce-management/internal/domain/associate"
	"github.com/claudioed/workforce-management/internal/domain/qualification"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// AssignLabor puts an associate on a path for a new interval. It validates
// the associate holds the path's required certification and is not on
// break, then ends any prior ACTIVE assignment for that associate before
// starting the new one — the double-booking invariant is enforced by
// construction (see assignment.LaborAssignment), never by rejecting the
// second call.
//
// Path -> required certification is a naming convention in this context: a
// path's required certification is, by default, the Certification with the
// same name as the PathId (e.g. path "pack" requires certification
// "pack"). When a Catalogue is wired, that name is the RESOLVED path
// family's canonical prefix rather than the raw caller-supplied id: the
// catalogue (ADR-0013) recognizes "PICK", "pick" and "pick-zone-a" as one
// family, so all three require certification "pick" — an exact raw-id
// match here would reject a certified associate over a case variant or
// zone suffix (the 2026-10 ADR-conformance fix; see ADR-0009's amendment).
//
// During the strangler window of ADR 0047 the associate qualifies when EITHER
// the legacy certification list holds that string OR the local copy of
// workforce-scheduling's qualification events holds a non-revoked qualification
// named exactly that string whose window contains the UTC day of the clock (an
// interim limit: the producer's days are the site's local dates and this gate has
// neither the shift's date nor the site's zone yet, see ADR 0047).
type AssignLabor struct {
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
	// Catalogue normalises the required-certification name through the
	// path's canonical family (ADR-0013). Optional: nil keeps the raw
	// pathId-as-certification convention, which is the in-memory test
	// configuration's behaviour.
	Catalogue ports.PathCatalogue
	// Qualifications is the local copy of workforce-scheduling's qualification
	// events (ADR 0047), unioned with the legacy list. Optional: nil keeps the
	// legacy list as the only source.
	Qualifications ports.QualificationCopy
	// QualificationObserver makes the gate's source and a case-only mismatch
	// visible (ADR 0047). Optional: nil means "not observed".
	QualificationObserver ports.QualificationObserver
	// Metrics records every attempt on the workforce.labor_assignments
	// counter (ADR-0015 Tier 2). Optional: nil means "not instrumented".
	Metrics ports.LaborMetrics
	// UnitOfWork brackets every Save and the Publish atomically (ADR 0016).
	// Optional: nil means "no transactional backing" and the calls run back
	// to back, which is the in-memory / log-publisher configuration.
	UnitOfWork ports.UnitOfWork
}

// requiredCertification resolves the certification a path requires. A
// successful catalogue lookup yields the family's canonical prefix (the
// lower-case form certifications are documented in: "pack", "hazmat",
// "pick"); anything else falls back to the raw pathId, preserving the
// historical convention for catalogue-less configurations.
func requiredCertification(catalogue ports.PathCatalogue, pathId shared.PathId) shared.Certification {
	if catalogue != nil {
		if def, err := catalogue.Lookup(string(pathId)); err == nil && def.MatchPrefix != "" {
			return shared.Certification(def.MatchPrefix)
		}
	}
	return shared.Certification(pathId)
}

// Execute assigns associateId to pathId.
//
// Every attempt — accepted or rejected — is counted on the
// workforce.labor_assignments metric. That is observation only: it does not
// change what this use case decides or returns.
func (uc *AssignLabor) Execute(ctx context.Context, associateId shared.AssociateId, pathId shared.PathId) (*assignment.LaborAssignment, error) {
	return uc.ExecuteInitiatedBy(ctx, associateId, pathId, shared.Initiator{})
}

// ExecuteInitiatedBy is Execute for a call an agent made (MCP or A2A): the
// resulting LaborAssigned / LaborReassigned event carries initiator so the
// assignment is attributable. The zero Initiator (REST, internal callers)
// behaves exactly as Execute. Attribution never changes what is accepted or
// rejected.
func (uc *AssignLabor) ExecuteInitiatedBy(ctx context.Context, associateId shared.AssociateId, pathId shared.PathId, initiator shared.Initiator) (result *assignment.LaborAssignment, err error) {
	defer func() { recordLaborAssignment(ctx, uc.Metrics, pathId, err) }()

	shift, err := uc.Associates.FindByID(ctx, associateId)
	if err != nil {
		return nil, err
	}
	if err := shift.CanBeAssigned(); err != nil {
		return nil, err
	}

	now := uc.Clock.Now()
	hasCert, err := uc.holdsRequiredQualification(ctx, shift, requiredCertification(uc.Catalogue, pathId), now)
	if err != nil {
		return nil, err
	}

	la, err := uc.Assignments.FindByAssociateID(ctx, associateId)
	if err != nil {
		if !errors.Is(err, ports.ErrNotFound) {
			return nil, err
		}
		la = assignment.NewLaborAssignment(associateId)
	}

	priorHistoryLen := len(la.History())
	if err := la.AssignBy(pathId, hasCert, now, initiator); err != nil {
		return nil, err
	}

	shiftChanged := false
	if newHistory := la.History(); len(newHistory) > priorHistoryLen {
		closed := newHistory[len(newHistory)-1]
		limit, err := uc.WorkRules.Hours(ctx, shift.SiteCode(), uc.MaxHoursPerShift)
		if err != nil {
			return nil, err
		}
		if err := shift.LogHours(closed.Hours(now), limit); err != nil {
			return nil, err
		}
		shiftChanged = true
	}

	err = atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		if shiftChanged {
			if err := uc.Associates.Save(ctx, shift); err != nil {
				return err
			}
		}
		if err := uc.Assignments.Save(ctx, la); err != nil {
			return err
		}
		return uc.Events.Publish(ctx, la.PullEvents()...)
	})
	if err != nil {
		return nil, err
	}
	return la, nil
}

// The sides of the strangler union that can decide the gate (ADR 0047).
const (
	// GateSourceLegacy: the associate's own certification list held the string
	// and the local copy did not qualify them.
	GateSourceLegacy = "legacy"
	// GateSourceCopy: the local copy of the qualification events qualifies the
	// associate, whatever the legacy list holds.
	GateSourceCopy = "copy"
	// GateSourceNone: neither did, and the assignment is refused.
	GateSourceNone = "none"
)

// holdsRequiredQualification is the gate: the union of the legacy
// certification list (today's behaviour, unchanged) and the local copy of
// workforce-scheduling's qualifications, judged on the UTC day of now. The
// copy is asked FIRST so the source that decides names what the associate holds
// there: "copy" when the copy qualifies (even if the legacy list does too),
// "legacy" only when the legacy list alone does. A legacy-only decision is
// therefore the measure of what the strangler still has to move (ADR 0047).
// A failed copy read never changes a decision the legacy list already makes; it
// is an error only when nothing else qualifies the associate, never a silent
// refusal or grant.
func (uc *AssignLabor) holdsRequiredQualification(ctx context.Context, shift *associate.AssociateShift, required shared.Certification, now time.Time) (bool, error) {
	legacy := shift.HasCertification(required)
	var decision qualification.Decision
	if uc.Qualifications != nil {
		held, err := uc.Qualifications.ListByAssociate(ctx, shift.AssociateId())
		if err != nil && !legacy {
			return false, err
		}
		if err != nil && uc.QualificationObserver != nil {
			// The legacy list qualifies the associate, so the decision stands;
			// only this report tells that the copy cannot be read.
			uc.QualificationObserver.CopyReadFailed(ctx, shift.AssociateId(), err)
		}
		decision = qualification.Evaluate(held, string(required), qualification.DayOf(now))
	}
	if !decision.Qualifies && len(decision.CaseVariants) > 0 && uc.QualificationObserver != nil {
		uc.QualificationObserver.CaseMismatch(ctx, shift.AssociateId(), string(required), decision.CaseVariants)
	}
	source := GateSourceNone
	if decision.Qualifies {
		source = GateSourceCopy
	} else if legacy {
		source = GateSourceLegacy
	}
	if uc.QualificationObserver != nil {
		uc.QualificationObserver.GateSource(ctx, source)
	}
	return source != GateSourceNone, nil
}
