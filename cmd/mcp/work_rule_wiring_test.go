package main

import (
	"context"
	"testing"

	"github.com/claudioed/workforce-management/internal/adapters/outbound/events"
	"github.com/claudioed/workforce-management/internal/adapters/outbound/memory"
	"github.com/claudioed/workforce-management/internal/domain/pathcatalog"
	"github.com/claudioed/workforce-management/internal/domain/shared"
	"github.com/claudioed/workforce-management/internal/domain/workrule"
)

// This binary reads the local copy of workforce-scheduling's work-rule policy
// for the hours cap (ADR 0051) and never consumes it: cmd/workforce runs the
// consumer. AssignLabor must carry the resolver over the composed copy, with the
// environment limit alongside it as the fallback, or this binary would keep
// judging every site by MAX_HOURS_PER_SHIFT while the API judges by the policy.
func TestBuildDeps_ReadsTheWorkRulePolicyCopyForTheHoursCap(t *testing.T) {
	policies := memory.NewWorkRulePolicyRepo()
	if _, err := policies.Save(context.Background(), workrule.Policy{Site: "WH1", MaxShiftMinutes: 600, Version: 1}); err != nil {
		t.Fatal(err)
	}
	r := repos{
		associates:  memory.NewAssociateRepo(),
		shiftPlans:  memory.NewShiftPlanRepo(),
		assignments: memory.NewAssignmentRepo(),
		uow:         nopUnitOfWork{},
		workRules:   policies,
	}
	catalogue := pathcatalog.New([]pathcatalog.PathDefinition{{Id: "PACK", MatchPrefix: "pack"}})
	deps := buildDeps(r, events.NewLogPublisher(quietLogger()), catalogue, 8, quietLogger())

	wr := deps.AssignLabor.WorkRules
	if wr == nil || wr.Policies != policies {
		t.Fatal("AssignLabor must read the composed work-rule policy copy (ADR 0051)")
	}
	if wr.Observer == nil {
		t.Error("AssignLabor must carry the work-rule observer, so the source of the cap is counted here too")
	}
	if deps.AssignLabor.MaxHoursPerShift != 8 {
		t.Errorf("MaxHoursPerShift = %v, want 8 kept as the fallback", deps.AssignLabor.MaxHoursPerShift)
	}
	for site, want := range map[string]float64{"WH1": 10, "WH2": 8, "": 8} {
		if got, err := wr.Hours(context.Background(), shared.SiteCode(site), 8); err != nil || got != want {
			t.Errorf("cap for site %q = %v, %v; want %v (the policy where one is held, the fallback elsewhere)", site, got, err, want)
		}
	}
}
