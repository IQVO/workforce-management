package usecases

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/workforce-management/internal/adapters/outbound/memory"
	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/associate"
	"github.com/claudioed/workforce-management/internal/domain/shared"
	"github.com/claudioed/workforce-management/internal/domain/shiftplan"
	"github.com/claudioed/workforce-management/internal/domain/workrule"
)

// recordingCapObserver remembers each source the cap resolution reported.
type recordingCapObserver struct{ sources []string }

func (o *recordingCapObserver) CapSource(_ context.Context, source string) {
	o.sources = append(o.sources, source)
}
func (o *recordingCapObserver) MessageHandled(context.Context, string) {}
func (o *recordingCapObserver) Applied(context.Context, time.Time)     {}

// failingPolicies fails every read of the copy.
type failingPolicies struct{ ports.WorkRulePolicyCopy }

func (failingPolicies) Find(context.Context, shared.SiteCode) (workrule.Policy, bool, error) {
	return workrule.Policy{}, false, errBoom
}

func policyOf(t *testing.T, site string, minutes, version int) workrule.Policy {
	t.Helper()
	p, err := workrule.NewPolicy(site, minutes, version)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func copyWith(t *testing.T, policies ...workrule.Policy) *memory.WorkRulePolicyRepo {
	t.Helper()
	repo := memory.NewWorkRulePolicyRepo()
	for _, p := range policies {
		if _, err := repo.Save(context.Background(), p); err != nil {
			t.Fatal(err)
		}
	}
	return repo
}

// The cap resolution table of the use case: the site's policy decides when one
// is held, including when it is larger than the fallback; the fallback decides
// otherwise, exactly as before.
func TestWorkRuleCapHoursTable(t *testing.T) {
	const fallback = 8.0
	cases := []struct {
		label      string
		cap        *WorkRuleCap
		site       shared.SiteCode
		want       float64
		wantSource string
	}{
		{"a nil cap is the fallback", nil, "WH1", fallback, workrule.SourceFallback},
		{"a cap with no copy is the fallback", &WorkRuleCap{}, "WH1", fallback, workrule.SourceFallback},
		{"zero rows in the copy", &WorkRuleCap{Policies: copyWith(t)}, "WH1", fallback, workrule.SourceFallback},
		{"a policy below the fallback", &WorkRuleCap{Policies: copyWith(t, policyOf(t, "WH1", 360, 1))}, "WH1", 6, workrule.SourcePolicy},
		{"a policy equal to the fallback", &WorkRuleCap{Policies: copyWith(t, policyOf(t, "WH1", 480, 1))}, "WH1", 8, workrule.SourcePolicy},
		{"a policy larger than the fallback is authoritative", &WorkRuleCap{Policies: copyWith(t, policyOf(t, "WH1", 600, 1))}, "WH1", 10, workrule.SourcePolicy},
		{"another site's policy does not apply", &WorkRuleCap{Policies: copyWith(t, policyOf(t, "WH2", 600, 1))}, "WH1", fallback, workrule.SourceFallback},
		{"the site is compared byte for byte", &WorkRuleCap{Policies: copyWith(t, policyOf(t, "wh1", 600, 1))}, "WH1", fallback, workrule.SourceFallback},
		{"no site always uses the fallback", &WorkRuleCap{Policies: copyWith(t, policyOf(t, "WH1", 600, 1))}, "", fallback, workrule.SourceFallback},
	}
	for _, c := range cases {
		t.Run(c.label, func(t *testing.T) {
			obs := &recordingCapObserver{}
			if c.cap != nil {
				c.cap.Observer = obs
			}
			got, err := c.cap.Hours(context.Background(), c.site, fallback)
			if err != nil || got != c.want {
				t.Fatalf("Hours = %v, %v; want %v", got, err, c.want)
			}
			if c.cap != nil && (len(obs.sources) != 1 || obs.sources[0] != c.wantSource) {
				t.Fatalf("sources = %v, want exactly [%s]", obs.sources, c.wantSource)
			}
		})
	}
}

func TestWorkRuleCapAFailedReadIsAnErrorNotTheFallback(t *testing.T) {
	obs := &recordingCapObserver{}
	c := &WorkRuleCap{Policies: failingPolicies{}, Observer: obs}
	if got, err := c.Hours(context.Background(), "WH1", 8); !errors.Is(err, errBoom) || got != 0 {
		t.Fatalf("Hours = %v, %v; want the read error and no hours", got, err)
	}
	if len(obs.sources) != 0 {
		t.Fatalf("a failed read reported a source: %v", obs.sources)
	}
}

func TestWorkRuleCapAnAssociateWithNoSiteNeverReadsTheCopy(t *testing.T) {
	c := &WorkRuleCap{Policies: failingPolicies{}}
	if got, err := c.Hours(context.Background(), "", 8); err != nil || got != 8 {
		t.Fatalf("Hours = %v, %v; want the fallback without touching the copy", got, err)
	}
}

func startAtSite(t *testing.T, f *fixtures, id shared.AssociateId, site shared.SiteCode) {
	t.Helper()
	startAt(t, f, id, site, "pack", "stow")
}

// assignThenReassignAfter assigns pack, advances the clock and reassigns to stow:
// the reassignment closes an interval of that length and logs it against the cap.
func assignThenReassignAfter(f *fixtures, uc *AssignLabor, hours time.Duration) error {
	if _, err := uc.Execute(context.Background(), "assoc-1", "pack"); err != nil {
		return err
	}
	f.clock.now = f.clock.now.Add(hours)
	_, err := uc.Execute(context.Background(), "assoc-1", "stow")
	return err
}

// The policy decides the cap of AssignLabor for an associate with a site:
// 9 hours logged is refused by the 8 hour fallback and by a 6 hour policy, and
// accepted under a 10 hour policy, which is larger than the fallback.
func TestAssignLabor_TheSitePolicyDecidesTheCap(t *testing.T) {
	cases := []struct {
		label    string
		site     shared.SiteCode
		policies []workrule.Policy
		wantErr  bool
	}{
		{"no policy: the fallback of 8 refuses 9 hours", "WH1", nil, true},
		{"a policy for another site: the fallback refuses", "WH1", []workrule.Policy{policyOf(t, "WH2", 600, 1)}, true},
		{"a tighter policy refuses", "WH1", []workrule.Policy{policyOf(t, "WH1", 360, 1)}, true},
		{"a larger policy is authoritative and accepts", "WH1", []workrule.Policy{policyOf(t, "WH1", 600, 1)}, false},
		{"no siteCode on the associate: the fallback refuses whatever is held", "", []workrule.Policy{policyOf(t, "WH1", 600, 1)}, true},
	}
	for _, c := range cases {
		t.Run(c.label, func(t *testing.T) {
			f := newFixtures()
			startAtSite(t, f, "assoc-1", c.site)
			uc := &AssignLabor{Associates: f.associates, Assignments: f.assignments, Events: f.pub, Clock: f.clock, MaxHoursPerShift: 8,
				WorkRules: &WorkRuleCap{Policies: copyWith(t, c.policies...)}}
			err := assignThenReassignAfter(f, uc, 9*time.Hour)
			if c.wantErr != errors.Is(err, associate.ErrMaxHoursExceeded) || (!c.wantErr && err != nil) {
				t.Fatalf("err = %v, want max-hours refusal = %v", err, c.wantErr)
			}
		})
	}
}

func TestAssignLabor_AnUnreadablePolicyCopyFailsLoudly(t *testing.T) {
	f := newFixtures()
	startAtSite(t, f, "assoc-1", "WH1")
	uc := &AssignLabor{Associates: f.associates, Assignments: f.assignments, Events: f.pub, Clock: f.clock, MaxHoursPerShift: 8,
		WorkRules: &WorkRuleCap{Policies: failingPolicies{}}}
	if err := assignThenReassignAfter(f, uc, time.Hour); !errors.Is(err, errBoom) {
		t.Fatalf("err = %v, want the read failure, never a silent fallback", err)
	}
}

func TestEndAssociateShift_TheSitePolicyDecidesTheCap(t *testing.T) {
	cases := []struct {
		label    string
		site     shared.SiteCode
		policies []workrule.Policy
		wantErr  bool
	}{
		{"no policy: the fallback of 8 refuses 9 hours", "WH1", nil, true},
		{"a larger policy accepts", "WH1", []workrule.Policy{policyOf(t, "WH1", 600, 1)}, false},
		{"a tighter policy refuses", "WH1", []workrule.Policy{policyOf(t, "WH1", 360, 1)}, true},
		{"no siteCode: the fallback refuses", "", []workrule.Policy{policyOf(t, "WH1", 600, 1)}, true},
	}
	for _, c := range cases {
		t.Run(c.label, func(t *testing.T) {
			f := newFixtures()
			startAtSite(t, f, "assoc-1", c.site)
			assign := &AssignLabor{Associates: f.associates, Assignments: f.assignments, Events: f.pub, Clock: f.clock, MaxHoursPerShift: 24}
			if _, err := assign.Execute(context.Background(), "assoc-1", "pack"); err != nil {
				t.Fatal(err)
			}
			f.clock.now = f.clock.now.Add(9 * time.Hour)
			end := &EndAssociateShift{Associates: f.associates, Assignments: f.assignments, Events: f.pub, Clock: f.clock, MaxHoursPerShift: 8,
				WorkRules: &WorkRuleCap{Policies: copyWith(t, c.policies...)}}
			err := end.Execute(context.Background(), "assoc-1")
			if c.wantErr != errors.Is(err, associate.ErrMaxHoursExceeded) || (!c.wantErr && err != nil) {
				t.Fatalf("err = %v, want max-hours refusal = %v", err, c.wantErr)
			}
		})
	}
}

func TestCommitShiftPlan_TheSitePolicyDecidesTheHoursBound(t *testing.T) {
	// 2 heads: the fallback of 8 allows 16 planned hours; a 10 hour policy 20; a
	// 6 hour policy 12. The plan key is the site (ADR 0035).
	cases := []struct {
		label    string
		site     string
		hours    float64
		policies []workrule.Policy
		wantErr  bool
	}{
		{"no policy: 20 hours exceed the fallback bound", "WH1", 20, nil, true},
		{"a larger policy accepts 20 hours", "WH1", 20, []workrule.Policy{policyOf(t, "WH1", 600, 1)}, false},
		{"a larger policy still bounds 21 hours", "WH1", 21, []workrule.Policy{policyOf(t, "WH1", 600, 1)}, true},
		{"a tighter policy refuses 16 hours", "WH1", 16, []workrule.Policy{policyOf(t, "WH1", 360, 1)}, true},
		{"a plan key that is no site uses the fallback", "bldg-1", 16, []workrule.Policy{policyOf(t, "WH1", 360, 1)}, false},
	}
	for _, c := range cases {
		t.Run(c.label, func(t *testing.T) {
			f := newFixtures()
			uc := &CommitShiftPlan{ShiftPlans: f.shiftPlans, Events: f.pub, Clock: f.clock,
				InstalledCapacity: &fakeInstalledCapacityClient{capacityByCapability: map[shared.Capability]int{"pack": 10}},
				Catalogue:         testCatalogue(), MaxHoursPerShift: 8,
				WorkRules: &WorkRuleCap{Policies: copyWith(t, c.policies...)}}
			lines := []shiftplan.PathPlan{{PathId: "pack", PlannedHeads: 2, PlannedRate: 30, PlannedHours: c.hours}}
			_, err := uc.Execute(context.Background(), c.site, "shift-1", lines, map[shared.PathId]int{"pack": 10})
			if c.wantErr != errors.Is(err, shiftplan.ErrPlannedHoursExceedCapacity) || (!c.wantErr && err != nil) {
				t.Fatalf("err = %v, want planned-hours refusal = %v", err, c.wantErr)
			}
		})
	}
}

func TestCommitShiftPlan_AnUnreadablePolicyCopyFailsLoudly(t *testing.T) {
	f := newFixtures()
	uc := &CommitShiftPlan{ShiftPlans: f.shiftPlans, Events: f.pub, Clock: f.clock,
		InstalledCapacity: &fakeInstalledCapacityClient{capacityByCapability: map[shared.Capability]int{"pack": 10}},
		Catalogue:         testCatalogue(), MaxHoursPerShift: 8, WorkRules: &WorkRuleCap{Policies: failingPolicies{}}}
	lines := []shiftplan.PathPlan{{PathId: "pack", PlannedHeads: 2, PlannedRate: 30, PlannedHours: 8}}
	if _, err := uc.Execute(context.Background(), "WH1", "shift-1", lines, map[shared.PathId]int{"pack": 10}); !errors.Is(err, errBoom) {
		t.Fatalf("err = %v, want the read failure", err)
	}
}

// With no WorkRules wired the three use cases behave exactly as before.
func TestUseCasesWithoutWorkRulesKeepTheFallbackAlone(t *testing.T) {
	f := newFixtures()
	startAtSite(t, f, "assoc-1", "WH1")
	uc := &AssignLabor{Associates: f.associates, Assignments: f.assignments, Events: f.pub, Clock: f.clock, MaxHoursPerShift: 8}
	if err := assignThenReassignAfter(f, uc, 9*time.Hour); !errors.Is(err, associate.ErrMaxHoursExceeded) {
		t.Fatalf("err = %v, want the fallback refusal", err)
	}
}
