package memory

import (
	"context"
	"sync"
	"testing"

	"github.com/claudioed/workforce-management/internal/domain/shared"
	"github.com/claudioed/workforce-management/internal/domain/workrule"
)

func TestWorkRulePolicyRepo_FindMissingIsNotFound(t *testing.T) {
	_, found, err := NewWorkRulePolicyRepo().Find(context.Background(), "WH1")
	if err != nil || found {
		t.Fatalf("Find on an empty copy = found %v, err %v; want not found, nil", found, err)
	}
}

// Save applies the same version guard as the Postgres upsert: only a strictly
// greater version replaces the row, and it reports exactly when the row changed.
func TestWorkRulePolicyRepo_SaveAppliesOnlyAGreaterVersion(t *testing.T) {
	repo := NewWorkRulePolicyRepo()
	ctx := context.Background()
	for _, step := range []struct {
		label       string
		p           workrule.Policy
		wantChanged bool
		wantMinutes int
	}{
		{"first", workrule.Policy{Site: "WH1", MaxShiftMinutes: 600, Version: 1}, true, 600},
		{"higher", workrule.Policy{Site: "WH1", MaxShiftMinutes: 480, Version: 2}, true, 480},
		{"equal", workrule.Policy{Site: "WH1", MaxShiftMinutes: 900, Version: 2}, false, 480},
		{"lower", workrule.Policy{Site: "WH1", MaxShiftMinutes: 900, Version: 1}, false, 480},
	} {
		changed, err := repo.Save(ctx, step.p)
		if err != nil || changed != step.wantChanged {
			t.Fatalf("%s: Save = %v, %v; want changed=%v", step.label, changed, err, step.wantChanged)
		}
		if got, _, _ := repo.Find(ctx, "WH1"); got.MaxShiftMinutes != step.wantMinutes {
			t.Fatalf("%s: the copy holds %+v, want %d minutes", step.label, got, step.wantMinutes)
		}
	}
}

// Sites are keys compared byte for byte, like the "C"-collated column.
func TestWorkRulePolicyRepo_SitesAreExactKeys(t *testing.T) {
	repo := NewWorkRulePolicyRepo()
	ctx := context.Background()
	if _, err := repo.Save(ctx, workrule.Policy{Site: "WH1", MaxShiftMinutes: 600, Version: 1}); err != nil {
		t.Fatal(err)
	}
	for _, site := range []string{"wh1", "WH1 ", " WH1", "WH2"} {
		if _, found, _ := repo.Find(ctx, shared.SiteCode(site)); found {
			t.Errorf("site %q found, but only WH1 was saved", site)
		}
	}
}

func TestWorkRulePolicyRepo_RacingWritersLeaveTheHighestVersion(t *testing.T) {
	repo := NewWorkRulePolicyRepo()
	ctx := context.Background()
	var wg sync.WaitGroup
	for v := 1; v <= 40; v++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = repo.Save(ctx, workrule.Policy{Site: "WH1", MaxShiftMinutes: 60 + v, Version: v})
		}()
	}
	wg.Wait()
	if got, _, _ := repo.Find(ctx, "WH1"); got.Version != 40 || got.MaxShiftMinutes != 100 {
		t.Fatalf("the copy holds %+v, want version 40", got)
	}
}
