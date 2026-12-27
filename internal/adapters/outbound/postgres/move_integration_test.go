//go:build integration

package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/moverecommendation"
	"github.com/claudioed/workforce-management/internal/domain/shared"
	"github.com/claudioed/workforce-management/internal/domain/shiftplan"
)

// The move recommendation store against a real Postgres (ADR 0049).
func TestMoveRepo_ProjectionVersionsAndDecisions(t *testing.T) {
	pool := testPool(t)
	repo := NewMoveRepo(pool)
	ctx := context.Background()
	at := time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC)

	if err := NewUnitOfWork(pool).Execute(ctx, func(ctx context.Context) error { return repo.LockSite(ctx, "WH1") }); err != nil {
		t.Fatalf("lock: %v", err)
	}
	required := 3
	p := moverecommendation.Projection{SiteCode: "WH1", PathId: "PACK", State: "AT_RISK", RequiredHeads: &required,
		BacklogUnits: 7, EarliestAtRiskCutoff: &at, EvaluatedAt: at, Version: 2}
	for _, c := range []struct {
		version int64
		applied bool
	}{{2, true}, {2, false}, {1, false}, {3, true}} {
		p.Version = c.version
		applied, err := repo.SaveProjection(ctx, p)
		if err != nil || applied != c.applied {
			t.Fatalf("version %d: applied %v, %v", c.version, applied, err)
		}
	}
	got, err := repo.ListProjections(ctx, "WH1")
	if err != nil || len(got) != 1 || got[0].WorkingHeads != nil || *got[0].RequiredHeads != 3 ||
		got[0].Version != 3 || !got[0].EarliestAtRiskCutoff.Equal(at) {
		t.Fatalf("projections = %+v, %v", got, err)
	}

	rec := moverecommendation.Recommendation{ID: "r1", SiteCode: "WH1", ShiftId: "s1", From: "PICK", To: "PACK", Heads: 2,
		CutoffAt: at, CreatedAt: at, ExpiresAt: at.Add(moverecommendation.TTL()), Status: moverecommendation.Proposed}
	if err := repo.Save(ctx, rec); err != nil {
		t.Fatalf("insert: %v", err)
	}
	decided, _ := rec.Decide(moverecommendation.Accepted, at)
	if err := repo.Save(ctx, decided); err != nil {
		t.Fatalf("decide: %v", err)
	}
	if err := repo.Save(ctx, rec); !errors.Is(err, ports.ErrConcurrentModification) {
		t.Fatalf("a decided row changed: %v", err)
	}
	stored, err := repo.Find(ctx, "r1")
	if err != nil || stored.Status != moverecommendation.Accepted || stored.DecidedAt == nil {
		t.Fatalf("find = %+v, %v", stored, err)
	}
	if _, err := repo.Find(ctx, "nope"); !errors.Is(err, moverecommendation.ErrNotFound) {
		t.Fatalf("unknown id: %v", err)
	}
	for since, want := range map[time.Time]int{{}: 1, rec.ExpiresAt: 0} {
		list, err := repo.List(ctx, "WH1", "s1", since)
		if err != nil || len(list) != want {
			t.Fatalf("list since %v = %+v, %v", since, list, err)
		}
	}
}

func TestMoveLookups_LatestPlanAndWorkingRoster(t *testing.T) {
	pool := testPool(t)
	plans := NewShiftPlanRepo(pool)
	associates := NewAssociateRepo(pool)
	assignments := NewAssignmentRepo(pool)
	ctx := context.Background()

	if _, err := plans.LatestForSite(ctx, "WH1"); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("no plan: %v", err)
	}
	// A plan committed before migration 000009 has no commit time.
	if _, err := pool.Exec(ctx, `INSERT INTO shift_plan (building_id, shift_id) VALUES ('WH1', 'old')`); err != nil {
		t.Fatal(err)
	}
	for _, shiftId := range []string{"s1", "s2", "s1"} {
		lines := []shiftplan.PathPlan{{PathId: "pick", PlannedHeads: 1}}
		if err := plans.Save(ctx, shiftplan.Rehydrate("WH1", shiftId, lines)); err != nil {
			t.Fatalf("save %s: %v", shiftId, err)
		}
	}
	latest, err := plans.LatestForSite(ctx, "WH1")
	if err != nil || latest.ShiftId() != "s1" || len(latest.Lines()) != 1 {
		t.Fatalf("latest = %+v, %v", latest, err)
	}

	saveShiftAt(t, associates, "working", "WH1")
	saveShiftAt(t, associates, "resting", "WH1")
	saveShiftAt(t, associates, "elsewhere", "WH2")
	for _, id := range []string{"working", "resting", "elsewhere"} {
		assignToPath(t, assignments, id, "pick")
	}
	if _, err := pool.Exec(ctx, `UPDATE associate_shift SET on_break = TRUE WHERE associate_id = 'resting'`); err != nil {
		t.Fatal(err)
	}
	ids, err := assignments.WorkingOnPath(ctx, "WH1", "PICK")
	if err != nil || len(ids) != 1 || ids[0] != shared.AssociateId("working") {
		t.Fatalf("working = %v, %v", ids, err)
	}
}
