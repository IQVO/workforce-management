package usecases

import (
	"context"
	"errors"
	"time"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/moverecommendation"
	"github.com/claudioed/workforce-management/internal/domain/qualification"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// RecommendMoves runs the rule of ADR 0049 decision 2 for one site over the
// paths of its latest committed shift plan. It only records and publishes
// recommendations: no assignment changes.
type RecommendMoves struct {
	Store      ports.MoveRecommendations
	Plans      ports.CurrentShiftPlans
	Roster     ports.PathRoster
	Associates ports.AssociateRepo
	// Qualifications and Catalogue feed the same qualification check as
	// AssignLabor; both are optional.
	Qualifications ports.QualificationCopy
	Catalogue      ports.PathCatalogue
	Events         ports.EventPublisher
	Clock          ports.Clock
	NewID          func() string
}

// moveRun is one site's pass.
type moveRun struct {
	uc   *RecommendMoves
	ctx  context.Context
	site shared.SiteCode
	now  time.Time
	// planIds maps a canonical path id to the id the plan uses.
	planIds map[shared.PathId]shared.PathId
	working map[shared.PathId][]shared.AssociateId
}

// Execute runs inside the caller's unit of work, which holds the site lock.
func (uc *RecommendMoves) Execute(ctx context.Context, site shared.SiteCode) error {
	plan, err := uc.Plans.LatestForSite(ctx, string(site))
	if errors.Is(err, ports.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	run := &moveRun{uc: uc, ctx: ctx, site: site, now: uc.Clock.Now(),
		planIds: map[shared.PathId]shared.PathId{}, working: map[shared.PathId][]shared.AssociateId{}}
	for _, line := range plan.Lines() {
		run.planIds[line.PathId.Canonical()] = line.PathId
	}
	paths, err := run.paths()
	if err != nil {
		return err
	}
	live, err := uc.Store.List(ctx, site, plan.ShiftId(), run.now)
	if err != nil {
		return err
	}
	outcome, err := moverecommendation.Plan(run.now, paths, live, run.eligible)
	if err != nil {
		return err
	}
	return run.apply(plan.ShiftId(), outcome)
}

// paths are the projections of the planned paths with their local head counts.
func (r *moveRun) paths() ([]moverecommendation.Path, error) {
	projections, err := r.uc.Store.ListProjections(r.ctx, r.site)
	if err != nil {
		return nil, err
	}
	var out []moverecommendation.Path
	for _, p := range projections {
		if _, planned := r.planIds[p.PathId]; !planned {
			continue
		}
		ids, err := r.uc.Roster.WorkingOnPath(r.ctx, r.site, p.PathId)
		if err != nil {
			return nil, err
		}
		r.working[p.PathId] = ids
		out = append(out, moverecommendation.Path{Projection: p, Working: len(ids)})
	}
	return out, nil
}

// eligible counts the people on from who may be assigned to to.
func (r *moveRun) eligible(from, to shared.PathId) (int, error) {
	required := requiredCertification(r.uc.Catalogue, r.planIds[to])
	count := 0
	for _, id := range r.working[from] {
		ok, err := r.qualified(id, required)
		if err != nil {
			return 0, err
		}
		if ok {
			count++
		}
	}
	return count, nil
}

func (r *moveRun) qualified(id shared.AssociateId, required shared.Certification) (bool, error) {
	shift, err := r.uc.Associates.FindByID(r.ctx, id)
	if err != nil {
		return false, err
	}
	if shift.CanBeAssigned() != nil {
		return false, nil
	}
	if shift.HasCertification(required) || r.uc.Qualifications == nil {
		return shift.HasCertification(required), nil
	}
	held, err := r.uc.Qualifications.ListByAssociate(r.ctx, id)
	if err != nil {
		return false, err
	}
	return qualification.Evaluate(held, string(required), qualification.DayOf(r.now)).Qualifies, nil
}

func (r *moveRun) apply(shiftId string, outcome moverecommendation.Outcome) error {
	for _, rec := range outcome.Expire {
		rec.Status = moverecommendation.Expired
		if err := r.uc.Store.Save(r.ctx, rec); err != nil {
			return err
		}
	}
	events := make([]shared.DomainEvent, 0, len(outcome.Propose))
	for _, p := range outcome.Propose {
		rec := moverecommendation.Recommendation{
			ID: r.uc.NewID(), SiteCode: r.site, ShiftId: shiftId, From: p.From, To: p.To, Heads: p.Heads,
			CutoffAt: p.CutoffAt, CreatedAt: r.now, ExpiresAt: r.now.Add(moverecommendation.TTL()),
			Status: moverecommendation.Proposed,
		}
		if err := r.uc.Store.Save(r.ctx, rec); err != nil {
			return err
		}
		events = append(events, shared.NewLabourMoveRecommended(r.now, shared.LabourMove{
			RecommendationId: rec.ID, SiteCode: rec.SiteCode, ShiftId: rec.ShiftId, FromPathId: rec.From,
			ToPathId: rec.To, Heads: rec.Heads, CutoffAt: rec.CutoffAt, ExpiresAt: rec.ExpiresAt,
		}))
	}
	if len(events) == 0 {
		return nil
	}
	return r.uc.Events.Publish(r.ctx, events...)
}
