package usecases

import (
	"context"
	"errors"
	"testing"

	"github.com/claudioed/workforce-management/internal/adapters/outbound/memory"
	"github.com/claudioed/workforce-management/internal/domain/qualification"
)

func qGrant(t *testing.T, name, from, until string, version int) qualification.Record {
	t.Helper()
	r, err := qualification.NewGrant("EMP-1042", name, from, until, version)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func qRevoke(t *testing.T, name string, version int) qualification.Record {
	t.Helper()
	r, err := qualification.NewRevocation("EMP-1042", name, version)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

type failingQualifications struct {
	*memory.QualificationRepo
	findErr, saveErr error
	lostRace         bool
}

func (f failingQualifications) Find(ctx context.Context, key qualification.Key) (qualification.Record, bool, error) {
	if f.findErr != nil {
		return qualification.Record{}, false, f.findErr
	}
	return f.QualificationRepo.Find(ctx, key)
}

func (f failingQualifications) Save(ctx context.Context, r qualification.Record) (bool, error) {
	if f.saveErr != nil {
		return false, f.saveErr
	}
	if f.lostRace {
		// A writer that committed a greater version between this use case's Find
		// and its Save: the store's own guard turns the write into a no-op.
		return false, nil
	}
	return f.QualificationRepo.Save(ctx, r)
}

type qualificationStep struct {
	label       string
	id          string
	rec         qualification.Record
	wantOutcome string
	// want describes the copy afterwards: held version and whether revoked.
	wantVersion int
	wantRevoked bool
	wantUntil   qualification.Day
}

func runQualificationSteps(t *testing.T, steps []qualificationStep) {
	t.Helper()
	copyRepo := memory.NewQualificationRepo()
	uow := &recordingUnitOfWork{}
	uc := &RecordQualification{Qualifications: copyRepo, Processed: memory.NewProcessedEvents(), UnitOfWork: uow}
	ctx := context.Background()
	for _, s := range steps {
		got, err := uc.Execute(ctx, s.id, s.rec)
		if err != nil || got != s.wantOutcome {
			t.Fatalf("%s: outcome %q, err %v; want %q", s.label, got, err, s.wantOutcome)
		}
		held, found, _ := copyRepo.Find(ctx, s.rec.Key)
		if !found || held.Version != s.wantVersion || held.Revoked != s.wantRevoked || held.ValidUntil != s.wantUntil {
			t.Fatalf("%s: the copy holds %+v (found %v), want version %d revoked %v until %q", s.label, held, found, s.wantVersion, s.wantRevoked, s.wantUntil)
		}
	}
	if uow.opened != len(steps) || uow.rolledBack != 0 {
		t.Fatalf("unit of work opened %d (rolled back %d), want one committed scope per message", uow.opened, uow.rolledBack)
	}
}

func TestRecordQualification_AppliesTheVersionGuard(t *testing.T) {
	runQualificationSteps(t, []qualificationStep{
		{"first grant", "e1", qGrant(t, "forklift", "2026-12-01", "2027-11-30", 2), OutcomeApplied, 2, false, "2027-11-30"},
		{"renewal with a higher version", "e2", qGrant(t, "forklift", "2026-12-01", "2028-11-30", 4), OutcomeApplied, 4, false, "2028-11-30"},
		{"stale grant, lower version", "e3", qGrant(t, "forklift", "2026-12-01", "2026-12-02", 3), OutcomeStale, 4, false, "2028-11-30"},
		{"equal version is a no-op", "e4", qGrant(t, "forklift", "2026-12-01", "2026-12-03", 4), OutcomeStale, 4, false, "2028-11-30"},
		{"duplicate id, whatever it carries", "e2", qGrant(t, "forklift", "2026-12-01", "2030-01-01", 9), OutcomeDuplicate, 4, false, "2028-11-30"},
		{"revoke at a higher version", "e5", qRevoke(t, "forklift", 5), OutcomeApplied, 5, true, ""},
		{"stale grant behind the revoke", "e6", qGrant(t, "forklift", "2026-12-01", "2031-01-01", 4), OutcomeStale, 5, true, ""},
		{"grant again at a higher version", "e7", qGrant(t, "forklift", "2026-12-05", "", 6), OutcomeApplied, 6, false, ""},
		{"stale revoke behind the grant", "e8", qRevoke(t, "forklift", 5), OutcomeStale, 6, false, ""},
	})
}

func TestRecordQualification_ARevokeBeforeItsGrantIsATombstone(t *testing.T) {
	runQualificationSteps(t, []qualificationStep{
		{"revoke first", "e1", qRevoke(t, "Pick-Ünï", 5), OutcomeTombstoned, 5, true, ""},
		{"grant below the tombstone", "e2", qGrant(t, "Pick-Ünï", "2026-12-01", "", 3), OutcomeStale, 5, true, ""},
		{"grant at the tombstone's version", "e3", qGrant(t, "Pick-Ünï", "2026-12-01", "", 5), OutcomeStale, 5, true, ""},
		{"grant above the tombstone", "e4", qGrant(t, "Pick-Ünï", "2026-12-01", "", 6), OutcomeApplied, 6, false, ""},
		{"a second revoke is applied, not a tombstone", "e5", qRevoke(t, "Pick-Ünï", 7), OutcomeApplied, 7, true, ""},
	})
}

func TestRecordQualification_NamesAndAssociatesAreIndependentFacts(t *testing.T) {
	copyRepo := memory.NewQualificationRepo()
	uc := &RecordQualification{Qualifications: copyRepo, Processed: memory.NewProcessedEvents()}
	ctx := context.Background()
	// A lower-versioned grant of another name is still news: the producer's
	// version belongs to the whole profile.
	for i, r := range []qualification.Record{
		qGrant(t, "pick", "2026-12-01", "", 9),
		qGrant(t, "Pick", "2026-12-01", "", 3),
		qGrant(t, "pack", "2026-12-01", "", 4),
	} {
		if got, err := uc.Execute(ctx, string(rune('a'+i)), r); err != nil || got != OutcomeApplied {
			t.Fatalf("%s: outcome %q, err %v, want applied", r.Key.Name, got, err)
		}
	}
	other := qualification.Record{Key: qualification.Key{AssociateId: "EMP-2", Name: "pick"}, ValidFrom: "2026-12-01", Version: 2}
	if got, err := uc.Execute(ctx, "z", other); err != nil || got != OutcomeApplied {
		t.Fatalf("another associate: outcome %q, err %v, want applied", got, err)
	}
	held, _ := copyRepo.ListByAssociate(ctx, "EMP-1042")
	if len(held) != 3 {
		t.Fatalf("EMP-1042 holds %d rows, want pick, Pick and pack", len(held))
	}
}

func TestRecordQualification_RefusesAnInvalidRecordBeforeClaiming(t *testing.T) {
	claims := memory.NewProcessedEvents()
	uc := &RecordQualification{Qualifications: memory.NewQualificationRepo(), Processed: claims}
	bad := qualification.Record{Key: qualification.Key{AssociateId: "a", Name: "pick"}, ValidFrom: "2026-12-01", Version: 0}
	if got, err := uc.Execute(context.Background(), "evt-bad", bad); !errors.Is(err, qualification.ErrInvalidRecord) || got != "" {
		t.Fatalf("Execute = %q, %v; want ErrInvalidRecord", got, err)
	}
	if isNew, _ := claims.MarkProcessed(context.Background(), "evt-bad"); !isNew {
		t.Fatal("an invalid record claimed its id")
	}
}

func TestRecordQualification_FailuresRollTheScopeBack(t *testing.T) {
	cases := map[string]*RecordQualification{
		"claim fails": {Qualifications: memory.NewQualificationRepo(), Processed: failingClaims{err: errBoom}},
		"find fails":  {Qualifications: failingQualifications{QualificationRepo: memory.NewQualificationRepo(), findErr: errBoom}, Processed: memory.NewProcessedEvents()},
		"save fails":  {Qualifications: failingQualifications{QualificationRepo: memory.NewQualificationRepo(), saveErr: errBoom}, Processed: memory.NewProcessedEvents()},
	}
	for name, uc := range cases {
		t.Run(name, func(t *testing.T) {
			uow := &recordingUnitOfWork{}
			uc.UnitOfWork = uow
			outcome, err := uc.Execute(context.Background(), "evt-1", qGrant(t, "pick", "2026-12-01", "", 2))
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
// Save makes the store's guard refuse the write: the message is stale, never
// applied, so the counters and the last-applied gauge do not over-count.
func TestRecordQualification_ALostRaceIsStaleNotApplied(t *testing.T) {
	store := failingQualifications{QualificationRepo: memory.NewQualificationRepo(), lostRace: true}
	uc := &RecordQualification{Qualifications: store, Processed: memory.NewProcessedEvents(), UnitOfWork: &recordingUnitOfWork{}}
	got, err := uc.Execute(context.Background(), "evt-race", qGrant(t, "pick", "2026-12-01", "", 2))
	if err != nil || got != OutcomeStale {
		t.Fatalf("Execute = %q, %v; want %q (the store reported the row unchanged)", got, err, OutcomeStale)
	}
	if got, err := uc.Execute(context.Background(), "evt-race", qGrant(t, "pick", "2026-12-01", "", 2)); err != nil || got != OutcomeDuplicate {
		t.Fatalf("the id stays claimed after a lost race: %q, %v", got, err)
	}
}

func TestRecordQualification_ALostRaceOnARevocationIsStaleNotTombstoned(t *testing.T) {
	store := failingQualifications{QualificationRepo: memory.NewQualificationRepo(), lostRace: true}
	uc := &RecordQualification{Qualifications: store, Processed: memory.NewProcessedEvents()}
	if got, err := uc.Execute(context.Background(), "evt-race", qRevoke(t, "pick", 2)); err != nil || got != OutcomeStale {
		t.Fatalf("Execute = %q, %v; want %q", got, err, OutcomeStale)
	}
}

// countingQualifications counts the writes the use case asks the store for.
type countingQualifications struct {
	*memory.QualificationRepo
	saves int
}

func (c *countingQualifications) Save(ctx context.Context, r qualification.Record) (bool, error) {
	c.saves++
	return c.QualificationRepo.Save(ctx, r)
}

// A message the use case's own guard already knows to be stale never reaches
// the store: no write, no lock on the row.
func TestRecordQualification_AStaleMessageNeverWrites(t *testing.T) {
	store := &countingQualifications{QualificationRepo: memory.NewQualificationRepo()}
	uc := &RecordQualification{Qualifications: store, Processed: memory.NewProcessedEvents()}
	ctx := context.Background()
	for i, step := range []struct {
		rec  qualification.Record
		want string
	}{
		{qGrant(t, "pick", "2026-12-01", "", 4), OutcomeApplied},
		{qGrant(t, "pick", "2026-12-01", "", 3), OutcomeStale},
		{qGrant(t, "pick", "2026-12-01", "", 4), OutcomeStale},
		{qRevoke(t, "pick", 2), OutcomeStale},
	} {
		if got, err := uc.Execute(ctx, string(rune('a'+i)), step.rec); err != nil || got != step.want {
			t.Fatalf("step %d: %q, %v; want %q", i, got, err, step.want)
		}
	}
	if store.saves != 1 {
		t.Fatalf("the store was asked to write %d times, want 1 (only the applied message)", store.saves)
	}
}
