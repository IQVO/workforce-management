package usecases

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/claudioed/workforce-management/internal/adapters/outbound/memory"
	"github.com/claudioed/workforce-management/internal/domain/assignment"
	"github.com/claudioed/workforce-management/internal/domain/associate"
	"github.com/claudioed/workforce-management/internal/domain/moverecommendation"
	"github.com/claudioed/workforce-management/internal/domain/qualification"
	"github.com/claudioed/workforce-management/internal/domain/shared"
	"github.com/claudioed/workforce-management/internal/domain/shiftplan"
)

type moveSourceClock struct{ now time.Time }

func (c moveSourceClock) Now() time.Time { return c.now }

type moveSourceEvents struct{ n int }

func (e *moveSourceEvents) Publish(_ context.Context, events ...shared.DomainEvent) error {
	e.n += len(events)
	return nil
}

// moveSourceFixture is one associate "a1" working on PICK at site WH1, a donor
// PICK with one head too many and an at-risk PACK. The clock is on 2026-12-15.
type moveSourceFixture struct {
	copyRepo *memory.QualificationRepo
	observer *recordingObserver
	store    *memory.MoveRepo
	events   *moveSourceEvents
	uc       *RecommendMoves
	now      time.Time
}

func newMoveSourceFixture(t *testing.T, legacy ...shared.Certification) *moveSourceFixture {
	t.Helper()
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 8, 0, 0, 0, time.UTC)
	associates := memory.NewAssociateRepo()
	assignments := memory.NewAssignmentRepo().WithAssociates(associates)
	plans := memory.NewShiftPlanRepo()
	f := &moveSourceFixture{copyRepo: memory.NewQualificationRepo(), observer: &recordingObserver{},
		store: memory.NewMoveRepo(), events: &moveSourceEvents{}, now: now}
	mustMove(t, plans.Save(ctx, shiftplan.Rehydrate("WH1", "s1", []shiftplan.PathPlan{{PathId: "PICK"}, {PathId: "PACK"}})))
	mustMove(t, associates.Save(ctx, associate.RehydrateAtSite("a1", legacy, false, 0, false, 0, "WH1")))
	la := assignment.NewLaborAssignment("a1")
	mustMove(t, la.AssignBy("PICK", true, now, shared.Initiator{}))
	mustMove(t, assignments.Save(ctx, la))
	one, two, zero := 1, 2, 0
	cutoff := now.Add(time.Hour)
	for _, p := range []moverecommendation.Projection{
		{SiteCode: "WH1", PathId: "PICK", State: moverecommendation.StateOK, WorkingHeads: &one, RequiredHeads: &zero, EvaluatedAt: now, Version: 1},
		{SiteCode: "WH1", PathId: "PACK", State: moverecommendation.StateAtRisk, WorkingHeads: &zero, RequiredHeads: &two,
			BacklogUnits: 9, EarliestAtRiskCutoff: &cutoff, EvaluatedAt: now, Version: 1},
	} {
		if _, err := f.store.SaveProjection(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	f.uc = &RecommendMoves{Store: f.store, Plans: plans, Roster: assignments, Associates: associates,
		Qualifications: f.copyRepo, QualificationObserver: f.observer, Catalogue: testCatalogue(),
		Events: f.events, Clock: moveSourceClock{now}, NewID: func() string { return "rec-1" }}
	return f
}

func (f *moveSourceFixture) hold(t *testing.T, name string) {
	t.Helper()
	r, err := qualification.NewGrant("a1", name, "2026-12-01", "2026-12-31", 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.copyRepo.Save(context.Background(), r); err != nil {
		t.Fatal(err)
	}
}

func (f *moveSourceFixture) run(t *testing.T) (proposed int, err error) {
	t.Helper()
	if err = f.uc.Execute(context.Background(), "WH1"); err != nil {
		return 0, err
	}
	recs, err := f.store.List(context.Background(), "WH1", "s1", f.now)
	if err != nil {
		t.Fatal(err)
	}
	return len(recs), nil
}

func mustMove(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// Each of the three decisions of the gate is reported once, by name, through
// the observer the assignment gate uses.
func TestRecommendMoves_ReportsTheSourceThatQualifiedThePerson(t *testing.T) {
	cases := []struct {
		name       string
		legacy     []shared.Certification
		copyName   string // "" = the copy holds nothing
		wantMoves  int
		wantSource string
	}{
		{"the copy grants", nil, "pack", 1, GateSourceCopy},
		{"only the legacy list grants", []shared.Certification{"pack"}, "", 1, GateSourceLegacy},
		{"both: the copy is named", []shared.Certification{"pack"}, "pack", 1, GateSourceCopy},
		{"neither grants", nil, "", 0, GateSourceNone},
		{"the copy holds another family", nil, "pick", 0, GateSourceNone},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newMoveSourceFixture(t, c.legacy...)
			if c.copyName != "" {
				f.hold(t, c.copyName)
			}
			moves, err := f.run(t)
			if err != nil || moves != c.wantMoves {
				t.Fatalf("recommendations = %d, %v; want %d", moves, err, c.wantMoves)
			}
			if !slices.Equal(f.observer.sources, []string{c.wantSource}) {
				t.Fatalf("gate sources %v, want [%s]", f.observer.sources, c.wantSource)
			}
		})
	}
}

// The copy is read before the legacy list is allowed to decide: a legacy grant
// beside a broken copy still stands but the broken copy is reported, which only
// happens when the copy was asked.
func TestRecommendMoves_AsksTheCopyBeforeTheLegacyList(t *testing.T) {
	f := newMoveSourceFixture(t, "pack")
	f.uc.Qualifications = failingList{f.copyRepo}
	moves, err := f.run(t)
	if err != nil || moves != 1 {
		t.Fatalf("recommendations = %d, %v; want the legacy grant to stand", moves, err)
	}
	if !slices.Equal(f.observer.sources, []string{GateSourceLegacy}) {
		t.Fatalf("gate sources %v, want [legacy]", f.observer.sources)
	}
	if len(f.observer.readFailed) != 1 || !errors.Is(f.observer.readFailed[0], errBoom) || f.observer.readFailedA[0] != "a1" {
		t.Fatalf("read failures %v for %v, want one errBoom for a1", f.observer.readFailed, f.observer.readFailedA)
	}
}

// A copy that cannot be read, with nothing else to qualify the person, is an
// error that stops the run: neither a refusal nor a grant, and no source.
func TestRecommendMoves_ACopyReadErrorIsAnErrorNotAFallback(t *testing.T) {
	f := newMoveSourceFixture(t)
	f.uc.Qualifications = failingList{f.copyRepo}
	if _, err := f.run(t); !errors.Is(err, errBoom) {
		t.Fatalf("run = %v, want the read failure", err)
	}
	if len(f.observer.sources) != 0 || len(f.observer.readFailed) != 0 || f.events.n != 0 {
		t.Fatalf("sources %v, swallowed %v, events %d; want none", f.observer.sources, f.observer.readFailed, f.events.n)
	}
}

// Without a copy the legacy list decides alone and says so; without an
// observer nothing is reported and nothing changes.
func TestRecommendMoves_WithoutACopyOrAnObserver(t *testing.T) {
	f := newMoveSourceFixture(t, "pack")
	f.uc.Qualifications = nil
	if moves, err := f.run(t); err != nil || moves != 1 {
		t.Fatalf("recommendations = %d, %v; want 1", moves, err)
	}
	if !slices.Equal(f.observer.sources, []string{GateSourceLegacy}) {
		t.Fatalf("gate sources %v, want [legacy]", f.observer.sources)
	}
	g := newMoveSourceFixture(t, "pack")
	g.uc.QualificationObserver = nil
	if moves, err := g.run(t); err != nil || moves != 1 {
		t.Fatalf("recommendations without an observer = %d, %v; want 1", moves, err)
	}
}

// A case-only variant in the copy is reported exactly as the assignment gate
// does, and the run still decides by the exact string.
func TestRecommendMoves_ReportsACaseOnlyMismatch(t *testing.T) {
	f := newMoveSourceFixture(t)
	f.hold(t, "Pack")
	if moves, err := f.run(t); err != nil || moves != 0 {
		t.Fatalf("recommendations = %d, %v; want 0", moves, err)
	}
	if len(f.observer.mismatches) != 1 || !slices.Equal(f.observer.sources, []string{GateSourceNone}) {
		t.Fatalf("mismatches %+v, sources %v; want one report and source none", f.observer.mismatches, f.observer.sources)
	}
}
