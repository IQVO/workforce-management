package usecases_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/workforce-management/internal/adapters/outbound/memory"
	"github.com/claudioed/workforce-management/internal/application/usecases"
	"github.com/claudioed/workforce-management/internal/domain/assignment"
	"github.com/claudioed/workforce-management/internal/domain/associate"
	"github.com/claudioed/workforce-management/internal/domain/moverecommendation"
	"github.com/claudioed/workforce-management/internal/domain/shared"
	"github.com/claudioed/workforce-management/internal/domain/shiftplan"
)

type moveClock struct{ now time.Time }

func (c moveClock) Now() time.Time { return c.now }

type moveEvents struct{ got []shared.DomainEvent }

func (e *moveEvents) Publish(_ context.Context, events ...shared.DomainEvent) error {
	e.got = append(e.got, events...)
	return nil
}

type claims map[string]bool

func (c claims) MarkProcessed(_ context.Context, id string) (bool, error) {
	isNew := !c[id]
	c[id] = true
	return isNew, nil
}

// One PICK person holding the "pack" certification can be recommended to PACK,
// once, with counts only in the event.
func TestRecordProjection_RecommendsOnceAndClaimsTheEvent(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC)
	associates := memory.NewAssociateRepo()
	assignments := memory.NewAssignmentRepo().WithAssociates(associates)
	plans := memory.NewShiftPlanRepo()
	store := memory.NewMoveRepo()
	events := &moveEvents{}

	mustSave(t, plans.Save(ctx, shiftplan.Rehydrate("WH1", "s1", []shiftplan.PathPlan{{PathId: "pick"}, {PathId: "pack"}})))
	mustSave(t, associates.Save(ctx, associate.RehydrateAtSite("a1", []shared.Certification{"pack"}, false, 0, false, 0, "WH1")))
	la := assignment.NewLaborAssignment("a1")
	mustSave(t, la.AssignBy("pick", true, now, shared.Initiator{}))
	mustSave(t, assignments.Save(ctx, la))

	uc := &usecases.RecordProjection{Store: store, Processed: claims{}, Recommend: &usecases.RecommendMoves{
		Store: store, Plans: plans, Roster: assignments, Associates: associates,
		Events: events, Clock: moveClock{now}, NewID: func() string { return "rec-1" },
	}}
	one, two, zero := 1, 2, 0
	donor := moverecommendation.Projection{SiteCode: "WH1", PathId: "pick", State: moverecommendation.StateOK,
		WorkingHeads: &one, RequiredHeads: &zero, EvaluatedAt: now, Version: 1}
	cutoff := now.Add(time.Hour)
	receiver := moverecommendation.Projection{SiteCode: "WH1", PathId: "PACK", State: moverecommendation.StateAtRisk,
		WorkingHeads: &zero, RequiredHeads: &two, BacklogUnits: 9, EarliestAtRiskCutoff: &cutoff, EvaluatedAt: now, Version: 1}

	for i, c := range []struct {
		id      string
		p       moverecommendation.Projection
		applied bool
	}{{"e1", donor, true}, {"e2", receiver, true}, {"e2", receiver, false}, {"e3", receiver, false}} {
		applied, err := uc.Execute(ctx, c.id, c.p)
		if err != nil || applied != c.applied {
			t.Fatalf("step %d: applied %v, %v", i, applied, err)
		}
	}
	if len(events.got) != 1 {
		t.Fatalf("events = %+v", events.got)
	}
	got := events.got[0].(shared.LabourMoveRecommended).LabourMove
	want := shared.LabourMove{RecommendationId: "rec-1", SiteCode: "WH1", ShiftId: "s1", FromPathId: "PICK",
		ToPathId: "PACK", Heads: 1, CutoffAt: cutoff, ExpiresAt: now.Add(moverecommendation.TTL())}
	if got != want {
		t.Fatalf("move = %+v", got)
	}

	desk := &usecases.DecideRecommendation{Store: store, Clock: moveClock{now}}
	if _, err := desk.Execute(ctx, "WH2", "s1", "rec-1", moverecommendation.Accepted); !errors.Is(err, moverecommendation.ErrNotFound) {
		t.Fatalf("another site: %v", err)
	}
	if _, err := desk.Execute(ctx, "WH1", "s1", "\x00", moverecommendation.Accepted); !errors.Is(err, moverecommendation.ErrNotFound) {
		t.Fatalf("unstorable id: %v", err)
	}
	if list, err := desk.List(ctx, "WH1", "\x00"); err != nil || len(list) != 0 {
		t.Fatalf("unstorable shift: %v %v", list, err)
	}
	if _, err := uc.Execute(ctx, "e4", moverecommendation.Projection{}); !errors.Is(err, moverecommendation.ErrInvalidProjection) {
		t.Fatalf("invalid: %v", err)
	}
}

func mustSave(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
