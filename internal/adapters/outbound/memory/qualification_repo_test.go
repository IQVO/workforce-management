package memory

import (
	"context"
	"testing"

	"github.com/claudioed/workforce-management/internal/domain/qualification"
)

func rec(t *testing.T, associate, name string, version int) qualification.Record {
	t.Helper()
	r, err := qualification.NewGrant(associate, name, "2026-12-01", "", version)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// Save reports whether the row changed, exactly as the Postgres store does: a
// greater version replaces (true), an equal or lower one is a no-op (false).
func TestQualificationRepo_SaveReportsWhetherTheRowChanged(t *testing.T) {
	repo := NewQualificationRepo()
	ctx := context.Background()
	key := qualification.Key{AssociateId: "EMP-1", Name: "pick"}
	for _, step := range []struct {
		label       string
		save        qualification.Record
		wantChanged bool
		wantVersion int
	}{
		{"first row", rec(t, "EMP-1", "pick", 3), true, 3},
		{"equal version", rec(t, "EMP-1", "pick", 3), false, 3},
		{"lower version", rec(t, "EMP-1", "pick", 2), false, 3},
		{"higher version", rec(t, "EMP-1", "pick", 4), true, 4},
		{"another name is its own row", rec(t, "EMP-1", "Pick", 1), true, 4},
	} {
		changed, err := repo.Save(ctx, step.save)
		if err != nil || changed != step.wantChanged {
			t.Fatalf("%s: Save = %v, %v; want changed=%v", step.label, changed, err, step.wantChanged)
		}
		if got, _, _ := repo.Find(ctx, key); got.Version != step.wantVersion {
			t.Fatalf("%s: the row holds version %d, want %d", step.label, got.Version, step.wantVersion)
		}
	}
}

func TestQualificationRepo_ListsOnlyTheAssociatesRows(t *testing.T) {
	repo := NewQualificationRepo()
	ctx := context.Background()
	for _, r := range []qualification.Record{rec(t, "EMP-1", "pick", 2), rec(t, "EMP-1", "Pick", 2), rec(t, "EMP-2", "pick", 2)} {
		if _, err := repo.Save(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := repo.ListByAssociate(ctx, "EMP-1"); err != nil || len(got) != 2 {
		t.Fatalf("EMP-1 lists %d rows, %v; want 2", len(got), err)
	}
	if got, err := repo.ListByAssociate(ctx, "EMP-3"); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("EMP-3 lists %#v, %v; want an empty non-nil slice", got, err)
	}
}
