//go:build integration

package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/workforce-management/internal/domain/associate"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// Head counts per path against a real Postgres (ADR 0049).
func TestHeadcountRepo_CountsAndVersions(t *testing.T) {
	pool := testPool(t)
	associates := NewAssociateRepo(pool)
	assignments := NewAssignmentRepo(pool)
	repo := NewHeadcountRepo(pool)
	ctx := context.Background()

	saveShiftAt(t, associates, "working", "WH1")
	onBreak := saveShiftAt(t, associates, "resting", "WH1")
	ended := saveShiftAt(t, associates, "gone", "WH1")
	saveShiftAt(t, associates, "nowhere", "")
	for _, id := range []string{"working", "resting", "gone", "nowhere"} {
		assignToPath(t, assignments, id, "pack")
	}
	rest := associate.RehydrateAtSite("resting", nil, true, 0, false, onBreak.Version()+1, "WH1")
	gone := associate.RehydrateAtSite("gone", nil, false, 0, true, ended.Version()+1, "WH1")
	for _, a := range []*associate.AssociateShift{rest, gone} {
		if _, err := pool.Exec(ctx, `UPDATE associate_shift SET on_break = $2, ended = $3 WHERE associate_id = $1`,
			string(a.AssociateId()), a.IsOnBreak(), a.Ended()); err != nil {
			t.Fatalf("update shift: %v", err)
		}
	}

	uow := NewUnitOfWork(pool)
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	err := uow.Execute(ctx, func(ctx context.Context) error {
		if err := repo.LockSampling(ctx); err != nil {
			return err
		}
		got, err := repo.CountByPath(ctx)
		if err != nil {
			return err
		}
		want := shared.PathHeadcount{SiteCode: "WH1", PathId: "pack", Working: 1, OnBreak: 1}
		if len(got) != 1 || got[0] != want {
			t.Errorf("CountByPath = %+v, want [%+v]", got, want)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("sample: %v", err)
	}

	sample := shared.PathHeadcount{SiteCode: "WH1", PathId: "PACK", Working: 1, OnBreak: 1}
	for want := int64(1); want <= 2; want++ {
		version, err := repo.RecordSample(ctx, sample)
		if err != nil || version != want {
			t.Fatalf("RecordSample = %d, %v; want %d", version, err, want)
		}
	}
	if last, err := repo.LastSampled(ctx); err != nil || len(last) != 1 || last[0] != sample {
		t.Fatalf("LastSampled = %+v, %v; want [%+v]", last, err, sample)
	}
	if _, err := repo.RecordSample(ctx, shared.PathHeadcount{SiteCode: "WH1", PathId: "PACK"}); err != nil {
		t.Fatalf("record empty: %v", err)
	}
	if last, err := repo.LastSampled(ctx); err != nil || len(last) != 0 {
		t.Fatalf("an emptied key must not be returned, got %+v, %v", last, err)
	}
}
