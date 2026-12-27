package usecases

import (
	"context"
	"errors"
	"testing"

	"github.com/claudioed/workforce-management/internal/adapters/outbound/memory"
	"github.com/claudioed/workforce-management/internal/domain/shared"
	"github.com/claudioed/workforce-management/internal/domain/workrule"
)

type policyStep struct {
	label       string
	id          string
	policy      workrule.Policy
	wantOutcome string
	// want describes the copy afterwards: the held version and minutes.
	wantVersion int
	wantMinutes int
}

func runPolicySteps(t *testing.T, steps []policyStep) {
	t.Helper()
	repo := memory.NewWorkRulePolicyRepo()
	uow := &recordingUnitOfWork{}
	uc := &RecordWorkRulePolicy{Policies: repo, Processed: memory.NewProcessedEvents(), UnitOfWork: uow}
	ctx := context.Background()
	for _, s := range steps {
		got, err := uc.Execute(ctx, s.id, s.policy)
		if err != nil || got != s.wantOutcome {
			t.Fatalf("%s: outcome %q, err %v; want %q", s.label, got, err, s.wantOutcome)
		}
		held, found, _ := repo.Find(ctx, s.policy.Site)
		if !found || held.Version != s.wantVersion || held.MaxShiftMinutes != s.wantMinutes {
			t.Fatalf("%s: the copy holds %+v (found %v), want version %d, %d minutes", s.label, held, found, s.wantVersion, s.wantMinutes)
		}
	}
	if uow.opened != len(steps) || uow.rolledBack != 0 {
		t.Fatalf("unit of work opened %d (rolled back %d), want one committed scope per message", uow.opened, uow.rolledBack)
	}
}

func TestRecordWorkRulePolicy_AppliesTheVersionGuard(t *testing.T) {
	runPolicySteps(t, []policyStep{
		{"first definition", "e1", policyOf(t, "WH1", 600, 1), OutcomeApplied, 1, 600},
		{"a change at a higher version", "e2", policyOf(t, "WH1", 480, 2), OutcomeApplied, 2, 480},
		{"a stale change, lower version", "e3", policyOf(t, "WH1", 900, 1), OutcomeStale, 2, 480},
		{"an equal version is a no-op", "e4", policyOf(t, "WH1", 900, 2), OutcomeStale, 2, 480},
		{"a duplicate id, whatever it carries", "e2", policyOf(t, "WH1", 960, 9), OutcomeDuplicate, 2, 480},
		{"a gap in the versions is still news", "e5", policyOf(t, "WH1", 720, 5), OutcomeApplied, 5, 720},
	})
}

func TestRecordWorkRulePolicy_SitesAreIndependentFacts(t *testing.T) {
	runPolicySteps(t, []policyStep{
		{"WH1 at version 7", "e1", policyOf(t, "WH1", 600, 7), OutcomeApplied, 7, 600},
		{"WH2 at version 1 is not behind WH1", "e2", policyOf(t, "WH2", 480, 1), OutcomeApplied, 1, 480},
		{"wh1 is another site", "e3", policyOf(t, "wh1", 420, 1), OutcomeApplied, 1, 420},
	})
}

func TestRecordWorkRulePolicy_RefusesAnInvalidPolicyBeforeClaiming(t *testing.T) {
	claims := memory.NewProcessedEvents()
	uc := &RecordWorkRulePolicy{Policies: memory.NewWorkRulePolicyRepo(), Processed: claims}
	for _, bad := range []workrule.Policy{
		{Site: "WH1", MaxShiftMinutes: 961, Version: 1},
		{Site: "WH1", MaxShiftMinutes: 59, Version: 1},
		{Site: "", MaxShiftMinutes: 480, Version: 1},
		{Site: "WH1", MaxShiftMinutes: 480, Version: 0},
	} {
		if got, err := uc.Execute(context.Background(), "evt-bad", bad); !errors.Is(err, workrule.ErrInvalidPolicy) || got != "" {
			t.Fatalf("%+v: Execute = %q, %v; want ErrInvalidPolicy", bad, got, err)
		}
	}
	if isNew, _ := claims.MarkProcessed(context.Background(), "evt-bad"); !isNew {
		t.Fatal("an invalid policy claimed its id")
	}
}

// failingPolicyStore fails (or loses a race on) the copy while the rest is real.
type failingPolicyStore struct {
	*memory.WorkRulePolicyRepo
	findErr, saveErr error
	lostRace         bool
	saves            int
}

func (f *failingPolicyStore) Find(ctx context.Context, site shared.SiteCode) (workrule.Policy, bool, error) {
	if f.findErr != nil {
		return workrule.Policy{}, false, f.findErr
	}
	return f.WorkRulePolicyRepo.Find(ctx, site)
}

func (f *failingPolicyStore) Save(ctx context.Context, p workrule.Policy) (bool, error) {
	f.saves++
	if f.saveErr != nil {
		return false, f.saveErr
	}
	if f.lostRace {
		return false, nil
	}
	return f.WorkRulePolicyRepo.Save(ctx, p)
}

func TestRecordWorkRulePolicy_FailuresRollTheScopeBack(t *testing.T) {
	cases := map[string]*RecordWorkRulePolicy{
		"claim fails": {Policies: memory.NewWorkRulePolicyRepo(), Processed: failingClaims{err: errBoom}},
		"find fails":  {Policies: &failingPolicyStore{WorkRulePolicyRepo: memory.NewWorkRulePolicyRepo(), findErr: errBoom}, Processed: memory.NewProcessedEvents()},
		"save fails":  {Policies: &failingPolicyStore{WorkRulePolicyRepo: memory.NewWorkRulePolicyRepo(), saveErr: errBoom}, Processed: memory.NewProcessedEvents()},
	}
	for name, uc := range cases {
		t.Run(name, func(t *testing.T) {
			uow := &recordingUnitOfWork{}
			uc.UnitOfWork = uow
			outcome, err := uc.Execute(context.Background(), "evt-1", policyOf(t, "WH1", 480, 1))
			if !errors.Is(err, errBoom) || outcome != "" {
				t.Fatalf("Execute = %q, %v; want the failure and no outcome", outcome, err)
			}
			if uow.rolledBack != 1 {
				t.Fatalf("rolled back %d scopes, want 1", uow.rolledBack)
			}
		})
	}
}

// A writer that commits a greater version between this message's Find and its
// Save makes the store's guard refuse the write: stale, never applied.
func TestRecordWorkRulePolicy_ALostRaceIsStaleNotApplied(t *testing.T) {
	store := &failingPolicyStore{WorkRulePolicyRepo: memory.NewWorkRulePolicyRepo(), lostRace: true}
	uc := &RecordWorkRulePolicy{Policies: store, Processed: memory.NewProcessedEvents(), UnitOfWork: &recordingUnitOfWork{}}
	got, err := uc.Execute(context.Background(), "evt-race", policyOf(t, "WH1", 480, 2))
	if err != nil || got != OutcomeStale {
		t.Fatalf("Execute = %q, %v; want %q", got, err, OutcomeStale)
	}
	if got, err := uc.Execute(context.Background(), "evt-race", policyOf(t, "WH1", 480, 2)); err != nil || got != OutcomeDuplicate {
		t.Fatalf("the id stays claimed after a lost race: %q, %v", got, err)
	}
}

// A message the use case's own guard already knows to be stale never reaches the
// store: no write, no lock on the row.
func TestRecordWorkRulePolicy_AStaleMessageNeverWrites(t *testing.T) {
	store := &failingPolicyStore{WorkRulePolicyRepo: memory.NewWorkRulePolicyRepo()}
	uc := &RecordWorkRulePolicy{Policies: store, Processed: memory.NewProcessedEvents()}
	ctx := context.Background()
	for i, step := range []struct {
		p    workrule.Policy
		want string
	}{
		{policyOf(t, "WH1", 480, 4), OutcomeApplied},
		{policyOf(t, "WH1", 600, 3), OutcomeStale},
		{policyOf(t, "WH1", 600, 4), OutcomeStale},
	} {
		if got, err := uc.Execute(ctx, string(rune('a'+i)), step.p); err != nil || got != step.want {
			t.Fatalf("step %d: %q, %v; want %q", i, got, err, step.want)
		}
	}
	if store.saves != 1 {
		t.Fatalf("the store was asked to write %d times, want 1 (only the applied message)", store.saves)
	}
}
