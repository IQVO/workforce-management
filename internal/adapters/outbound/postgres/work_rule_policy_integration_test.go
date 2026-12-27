//go:build integration

package postgres

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/shared"
	"github.com/claudioed/workforce-management/internal/domain/workrule"
)

// workRulePool cleans the work-rule copy and its claim table on the shared
// migrated pool from TestMain.
func workRulePool(t *testing.T) *WorkRulePolicyRepo {
	t.Helper()
	pool := testPool(t)
	for _, table := range []string{"site_work_rule_policy", "work_rule_consumed_events"} {
		if _, err := pool.Exec(context.Background(), "DELETE FROM "+table); err != nil {
			t.Fatalf("clean %s: %v", table, err)
		}
	}
	return NewWorkRulePolicyRepo(pool)
}

func policyRec(t *testing.T, site string, minutes, version int) workrule.Policy {
	t.Helper()
	p, err := workrule.NewPolicy(site, minutes, version)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestWorkRulePolicyRepo_FindMissingRowIsNotFound(t *testing.T) {
	repo := workRulePool(t)
	_, found, err := repo.Find(context.Background(), "WH1")
	if err != nil || found {
		t.Fatalf("Find on an empty copy = found %v, err %v; want not found, nil", found, err)
	}
}

// The store enforces the version guard on its own: only a strictly greater
// version replaces the row, an equal or older one is a no-op.
func TestWorkRulePolicyRepo_SaveAppliesOnlyAGreaterVersion(t *testing.T) {
	repo := workRulePool(t)
	ctx := context.Background()
	for _, step := range []struct {
		label string
		save  workrule.Policy
		want  workrule.Policy
	}{
		{"first definition", policyRec(t, "WH1", 600, 1), policyRec(t, "WH1", 600, 1)},
		{"a change", policyRec(t, "WH1", 480, 2), policyRec(t, "WH1", 480, 2)},
		{"an equal version", policyRec(t, "WH1", 900, 2), policyRec(t, "WH1", 480, 2)},
		{"an older version", policyRec(t, "WH1", 900, 1), policyRec(t, "WH1", 480, 2)},
		{"a gap in the versions", policyRec(t, "WH1", 720, 7), policyRec(t, "WH1", 720, 7)},
	} {
		changed, err := repo.Save(ctx, step.save)
		if err != nil {
			t.Fatalf("%s: Save: %v", step.label, err)
		}
		if changed != (step.want == step.save) {
			t.Fatalf("%s: Save reported changed=%v, want %v (the row changes exactly when the write wins)", step.label, changed, step.want == step.save)
		}
		got, found, err := repo.Find(ctx, "WH1")
		if err != nil || !found || got != step.want {
			t.Fatalf("%s: Find = %+v (found %v, err %v), want %+v", step.label, got, found, err, step.want)
		}
	}
}

// A site is a key compared byte for byte: case and surrounding blanks make
// distinct rows, and one site's policy never answers for another.
func TestWorkRulePolicyRepo_SitesAreExactKeys(t *testing.T) {
	repo := workRulePool(t)
	ctx := context.Background()
	for i, site := range []string{"WH1", "wh1", "WH1 ", " WH1", "WH2"} {
		if _, err := repo.Save(ctx, policyRec(t, site, 60+60*i, 1)); err != nil {
			t.Fatalf("Save %q: %v", site, err)
		}
	}
	for i, site := range []string{"WH1", "wh1", "WH1 ", " WH1", "WH2"} {
		got, found, err := repo.Find(ctx, shared.SiteCode(site))
		if err != nil || !found || got.MaxShiftMinutes != 60+60*i {
			t.Fatalf("Find %q = %+v (found %v, err %v), want %d minutes", site, got, found, err, 60+60*i)
		}
	}
	if _, found, _ := repo.Find(ctx, "Wh1"); found {
		t.Fatal("a site that differs only by case must not be found")
	}
}

// The key column's collation is pinned by a test on the catalogue: the test
// image is alpine, whose libc orders bytes, so the contract passes there and
// would fail on a Debian database.
func TestSiteWorkRulePolicyKeyIsCollatedC(t *testing.T) {
	var coll string
	err := testPool(t).QueryRow(context.Background(), `
		SELECT COALESCE(collation_name, '') FROM information_schema.columns
		WHERE table_name = 'site_work_rule_policy' AND column_name = 'site'`).Scan(&coll)
	if err != nil || coll != "C" {
		t.Fatalf("collation of site = %q, %v; want C", coll, err)
	}
}

// The CHECK constraints are a backstop for a writer that is not this service.
func TestSiteWorkRulePolicyConstraintsRefuseBrokenRows(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	refused := map[string]string{
		"59 minutes":          `INSERT INTO site_work_rule_policy (site, max_shift_minutes, version) VALUES ('a', 59, 1)`,
		"961 minutes":         `INSERT INTO site_work_rule_policy (site, max_shift_minutes, version) VALUES ('a', 961, 1)`,
		"zero minutes":        `INSERT INTO site_work_rule_policy (site, max_shift_minutes, version) VALUES ('a', 0, 1)`,
		"version zero":        `INSERT INTO site_work_rule_policy (site, max_shift_minutes, version) VALUES ('a', 480, 0)`,
		"an empty site":       `INSERT INTO site_work_rule_policy (site, max_shift_minutes, version) VALUES ('', 480, 1)`,
		"a 65-byte site":      `INSERT INTO site_work_rule_policy (site, max_shift_minutes, version) VALUES (repeat('s', 65), 480, 1)`,
		"a 33-rune 66 bytes":  `INSERT INTO site_work_rule_policy (site, max_shift_minutes, version) VALUES (repeat('é', 33), 480, 1)`,
		"a missing minutes":   `INSERT INTO site_work_rule_policy (site, version) VALUES ('a', 1)`,
		"a duplicate of site": `INSERT INTO site_work_rule_policy (site, max_shift_minutes, version) VALUES ('dup', 480, 1), ('dup', 480, 2)`,
	}
	for label, stmt := range refused {
		if _, err := pool.Exec(ctx, stmt); err == nil {
			t.Errorf("%s: the insert was accepted", label)
		}
	}
	for _, ok := range []string{
		`INSERT INTO site_work_rule_policy (site, max_shift_minutes, version) VALUES (repeat('s', 64), 60, 1)`,
		`INSERT INTO site_work_rule_policy (site, max_shift_minutes, version) VALUES (repeat('é', 32), 960, 1)`,
	} {
		if _, err := pool.Exec(ctx, ok); err != nil {
			t.Errorf("a row the contract allows was refused (%.60s): %v", ok, err)
		}
	}
	if _, err := pool.Exec(ctx, "DELETE FROM site_work_rule_policy"); err != nil {
		t.Fatal(err)
	}
}

// Writers racing on one site leave the highest version, whatever the order.
func TestWorkRulePolicyRepo_RacingWritersLeaveTheHighestVersion(t *testing.T) {
	repo := workRulePool(t)
	ctx := context.Background()
	const writers = 12
	recs := make([]workrule.Policy, 0, writers)
	for v := 1; v <= writers; v++ {
		recs = append(recs, policyRec(t, "WH1", 60+v, v))
	}
	errs := make(chan error, writers) // buffered: no writer can block past the test's end
	for _, rec := range recs {
		go func() { _, err := repo.Save(ctx, rec); errs <- err }()
	}
	for range writers {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	got, _, _ := repo.Find(ctx, "WH1")
	if got.Version != writers || got.MaxShiftMinutes != 60+writers {
		t.Fatalf("the copy holds %+v, want version %d", got, writers)
	}
}

// The claim and the upsert share one transaction: a rolled-back unit of work
// releases the claim, so the redelivered message is applied again.
func TestWorkRuleConsumedEvents_ClaimRollsBackWithTheUnitOfWork(t *testing.T) {
	repo := workRulePool(t)
	claims := NewWorkRuleConsumedEvents(mainPool)
	uow := NewUnitOfWork(mainPool)
	ctx := context.Background()
	boom := errors.New("boom")
	rec := policyRec(t, "WH1", 480, 1)

	// Failures inside the callback are returned, never t.Fatal'd: a Goexit in the
	// middle of the transaction would leave its connection checked out.
	err := uow.Execute(ctx, func(ctx context.Context) error {
		if isNew, err := claims.MarkProcessed(ctx, "evt-1"); err != nil || !isNew {
			return fmt.Errorf("first claim = %v: %w", isNew, err)
		}
		if _, err := repo.Save(ctx, rec); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("Execute = %v, want the rollback cause", err)
	}
	if _, found, _ := repo.Find(ctx, "WH1"); found {
		t.Fatal("the rolled-back upsert is visible")
	}
	if isNew, err := claims.MarkProcessed(ctx, "evt-1"); err != nil || !isNew {
		t.Fatalf("claim after rollback = %v, %v; want a fresh claim", isNew, err)
	}
	if again, err := claims.MarkProcessed(ctx, "evt-1"); err != nil || again {
		t.Fatalf("second committed claim = %v, %v; want a duplicate", again, err)
	}
}

// The migration goes down and up again: the down file drops exactly the two new
// tables and the up file recreates them with their CHECKs.
func TestWorkRuleMigrationDownAndUpAgain(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	_, thisFile, _, _ := runtime.Caller(0)
	dir := filepath.Join(filepath.Dir(thisFile), "..", "..", "..", "..", "migrations")
	count := func() int {
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM information_schema.tables WHERE table_name IN ('site_work_rule_policy', 'work_rule_consumed_events')`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	for _, step := range []struct {
		file string
		want int
	}{{"000010_site_work_rule_policy.down.sql", 0}, {"000010_site_work_rule_policy.up.sql", 2}} {
		runMigrationFile(t, ctx, pool, filepath.Join(dir, step.file))
		if got := count(); got != step.want {
			t.Fatalf("after %s the work-rule tables present = %d, want %d", step.file, got, step.want)
		}
	}
	if _, err := pool.Exec(ctx, `INSERT INTO site_work_rule_policy (site, max_shift_minutes, version) VALUES ('a', 961, 1)`); err == nil {
		t.Error("after down and up again a 961-minute policy is accepted")
	}
}

// A rejection by the data itself carries ports.ErrStoreRejected (the consumer
// parks it at once); a failure that is not the data's fault does not (it is
// retried). These run against the real server: the SQLSTATEs are Postgres's.
func TestWorkRulePolicyRepo_ClassifiesWhatTheStoreRefuses(t *testing.T) {
	repo := workRulePool(t)
	claims := NewWorkRuleConsumedEvents(mainPool)
	ctx := context.Background()
	over := workrule.Policy{Site: "WH1", MaxShiftMinutes: 961, Version: 1}
	nul := workrule.Policy{Site: "WH\x001", MaxShiftMinutes: 480, Version: 1}
	for label, rec := range map[string]workrule.Policy{"961 minutes (23514)": over, "a NUL in the site (22021)": nul} {
		if _, err := repo.Save(ctx, rec); !errors.Is(err, ports.ErrStoreRejected) {
			t.Errorf("%s: Save err = %v, want ports.ErrStoreRejected", label, err)
		}
	}
	if _, err := claims.MarkProcessed(ctx, "evt\x00nul"); !errors.Is(err, ports.ErrStoreRejected) {
		t.Errorf("a NUL in the event id: MarkProcessed err = %v, want ports.ErrStoreRejected", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := repo.Save(cancelled, policyRec(t, "WH1", 480, 1)); err == nil || errors.Is(err, ports.ErrStoreRejected) {
		t.Errorf("a cancelled context: Save err = %v, want a transient error that is not ErrStoreRejected", err)
	}
	if _, err := claims.MarkProcessed(cancelled, "evt-ok"); err == nil || errors.Is(err, ports.ErrStoreRejected) {
		t.Errorf("a cancelled context: MarkProcessed err = %v, want a transient error that is not ErrStoreRejected", err)
	}
}
