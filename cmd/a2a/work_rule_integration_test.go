//go:build integration

package main

import (
	"context"
	"testing"

	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/claudioed/workforce-management/internal/adapters/outbound/events"
	"github.com/claudioed/workforce-management/internal/domain/pathcatalog"
	"github.com/claudioed/workforce-management/internal/domain/shared"
	"github.com/claudioed/workforce-management/internal/domain/workrule"
)

// The booted binary: newRepos applies the migrations on a real Postgres and wires
// the Postgres copy of the work-rule policy into AssignLabor's cap. A policy
// saved in site_work_rule_policy (by cmd/workforce's consumer, in a deployment)
// is the cap of its site here, and a site without one keeps the fallback.
func TestBootedBinaryReadsTheWorkRulePolicyFromPostgres(t *testing.T) {
	ctx := context.Background()
	container, err := tcpostgres.Run(ctx, "postgres:16-alpine",
		tcpostgres.WithDatabase("workforce"), tcpostgres.WithUsername("workforce"), tcpostgres.WithPassword("workforce"),
		tcpostgres.BasicWaitStrategies())
	if err != nil {
		t.Fatalf("start postgres container: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(container) })
	url, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	r, closeRepos, err := newRepos(ctx, quietLogger(), url, url, migrationsDirForTest(t))
	if err != nil {
		t.Fatalf("newRepos: %v", err)
	}
	t.Cleanup(closeRepos)
	if _, err := r.workRules.Save(ctx, workrule.Policy{Site: "WH1", MaxShiftMinutes: 600, Version: 1}); err != nil {
		t.Fatal(err)
	}
	catalogue := pathcatalog.New([]pathcatalog.PathDefinition{{Id: "PACK", MatchPrefix: "pack"}})
	deps := buildDeps(r, events.NewLogPublisher(quietLogger()), catalogue, 8, quietLogger())
	for site, want := range map[string]float64{"WH1": 10, "WH2": 8, "": 8} {
		if got, err := deps.AssignLabor.WorkRules.Hours(ctx, shared.SiteCode(site), 8); err != nil || got != want {
			t.Errorf("cap for site %q = %v, %v; want %v", site, got, err, want)
		}
	}
}
