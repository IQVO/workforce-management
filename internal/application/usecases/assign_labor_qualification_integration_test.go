//go:build integration

package usecases_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/workforce-management/internal/adapters/outbound/postgres"
	"github.com/claudioed/workforce-management/internal/application/usecases"
	"github.com/claudioed/workforce-management/internal/domain/assignment"
	"github.com/claudioed/workforce-management/internal/domain/pathcatalog"
	"github.com/claudioed/workforce-management/internal/domain/qualification"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

type countingObserver struct{ mismatches int }

func (o *countingObserver) CaseMismatch(context.Context, shared.AssociateId, string, []string) {
	o.mismatches++
}
func (o *countingObserver) CopyReadFailed(context.Context, shared.AssociateId, error) {}
func (o *countingObserver) GateSource(context.Context, string)                        {}
func (o *countingObserver) MessageHandled(context.Context, string)                    {}
func (o *countingObserver) Applied(context.Context, time.Time)                        {}

// realCatalogue holds the five path families the fleet's catalogue declares.
func realCatalogue() *pathcatalog.Catalogue {
	return pathcatalog.New([]pathcatalog.PathDefinition{
		{Id: "PICK", MatchPrefix: "pick", RequiredCapabilities: []string{"pick"}},
		{Id: "PACK", MatchPrefix: "pack", RequiredCapabilities: []string{"pack"}},
		{Id: "REBIN", MatchPrefix: "rebin", RequiredCapabilities: []string{"rebin"}},
		{Id: "SLAM", MatchPrefix: "slam", RequiredCapabilities: []string{"slam"}},
		{Id: "RELOCATE", MatchPrefix: "relocate", RequiredCapabilities: []string{"relocate"}},
	})
}

// The gate over the real copy, the real catalogue values and the real
// repositories, with the clock on 2026-10-09: a qualification stored with the
// catalogue family's lower-case matchPrefix qualifies the family however the
// caller spells the path id, the window ends are inclusive, and a name that
// differs only by case grants nothing and is reported.
func TestUsecases_AssignLaborGateOverTheQualificationCopy(t *testing.T) {
	w := newWiredUsecases(t)
	ctx := context.Background()
	copyRepo := postgres.NewQualificationRepo(w.pool)
	record := &usecases.RecordQualification{Qualifications: copyRepo, Processed: postgres.NewQualificationConsumedEvents(w.pool), UnitOfWork: w.uow}
	observer := &countingObserver{}
	start := &usecases.StartAssociateShift{Associates: w.associates, Events: w.publisher, Clock: w.clock, UnitOfWork: w.uow}
	assign := &usecases.AssignLabor{
		Associates: w.associates, Assignments: w.assignments, Events: w.publisher, Clock: w.clock, MaxHoursPerShift: 8,
		Catalogue: realCatalogue(), Qualifications: copyRepo, QualificationObserver: observer, UnitOfWork: w.uow,
	}
	cases := []struct {
		label       string
		qualName    string
		from, until string
		path        shared.PathId
		legacy      []shared.Certification
		wantOK      bool
	}{
		{"pick for PICK", "pick", "2026-10-01", "", "PICK", nil, true},
		{"pick for pick-zone-a", "pick", "2026-10-01", "", "pick-zone-a", nil, true},
		{"pack for PACK", "pack", "2026-10-01", "2026-12-31", "PACK", nil, true},
		{"rebin for REBIN", "rebin", "2026-10-01", "", "REBIN", nil, true},
		{"slam for slam", "slam", "2026-10-01", "", "slam", nil, true},
		{"relocate for RELOCATE", "relocate", "2026-10-01", "", "RELOCATE", nil, true},
		{"last day of the window", "pick", "2026-10-01", "2026-10-09", "PICK", nil, true},
		{"first day of the window", "pick", "2026-10-09", "", "PICK", nil, true},
		{"expired the day before", "pick", "2026-09-01", "2026-10-08", "PICK", nil, false},
		{"not yet valid", "pick", "2026-10-10", "", "PICK", nil, false},
		{"Pick is not pick", "Pick", "2026-10-01", "", "PICK", nil, false},
		{"PICK is not pick", "PICK", "2026-10-01", "", "pick", nil, false},
		{"Pick does not rescue a pack-only legacy list", "Pick", "2026-10-01", "", "PICK", []shared.Certification{"pack"}, false},
		{"legacy alone still qualifies", "slam", "2026-10-01", "", "PICK", []shared.Certification{"pick"}, true},
	}
	wantMismatches := 0
	for i, c := range cases {
		id := shared.AssociateId("GATE-" + string(rune('A'+i)))
		if _, err := start.Execute(ctx, id, c.legacy); err != nil {
			t.Fatalf("%s: start shift: %v", c.label, err)
		}
		rec, err := qualification.NewGrant(string(id), c.qualName, c.from, c.until, 2)
		if err != nil {
			t.Fatal(err)
		}
		if outcome, err := record.Execute(ctx, "evt-"+string(id), rec); err != nil || outcome != usecases.OutcomeApplied {
			t.Fatalf("%s: record = %q, %v", c.label, outcome, err)
		}
		_, err = assign.Execute(ctx, id, c.path)
		switch {
		case c.wantOK && err != nil:
			t.Errorf("%s: assign = %v, want it accepted", c.label, err)
		case !c.wantOK && !errors.Is(err, assignment.ErrCertificationRequired):
			t.Errorf("%s: assign = %v, want ErrCertificationRequired", c.label, err)
		}
		if !c.wantOK && (c.qualName == "Pick" || c.qualName == "PICK") {
			wantMismatches++
		}
	}
	if observer.mismatches != wantMismatches {
		t.Errorf("case mismatches reported %d, want %d", observer.mismatches, wantMismatches)
	}
}

// A revocation that arrives before its grant is stored as a tombstone and the
// gate never sees the older grant that arrives after it.
func TestUsecases_AssignLaborGateHonoursATombstone(t *testing.T) {
	w := newWiredUsecases(t)
	ctx := context.Background()
	copyRepo := postgres.NewQualificationRepo(w.pool)
	record := &usecases.RecordQualification{Qualifications: copyRepo, Processed: postgres.NewQualificationConsumedEvents(w.pool), UnitOfWork: w.uow}
	start := &usecases.StartAssociateShift{Associates: w.associates, Events: w.publisher, Clock: w.clock, UnitOfWork: w.uow}
	assign := &usecases.AssignLabor{Associates: w.associates, Assignments: w.assignments, Events: w.publisher, Clock: w.clock,
		MaxHoursPerShift: 8, Catalogue: realCatalogue(), Qualifications: copyRepo, UnitOfWork: w.uow}
	if _, err := start.Execute(ctx, "TOMB-1", nil); err != nil {
		t.Fatal(err)
	}
	rev, _ := qualification.NewRevocation("TOMB-1", "pick", 5)
	old, _ := qualification.NewGrant("TOMB-1", "pick", "2026-10-01", "", 3)
	newer, _ := qualification.NewGrant("TOMB-1", "pick", "2026-10-01", "", 6)
	steps := []struct {
		id      string
		rec     qualification.Record
		outcome string
		wantOK  bool
	}{
		{"e1", rev, usecases.OutcomeTombstoned, false},
		{"e2", old, usecases.OutcomeStale, false},
		{"e3", newer, usecases.OutcomeApplied, true},
	}
	for _, s := range steps {
		if outcome, err := record.Execute(ctx, s.id, s.rec); err != nil || outcome != s.outcome {
			t.Fatalf("%s: record = %q, %v; want %q", s.id, outcome, err, s.outcome)
		}
		_, err := assign.Execute(ctx, "TOMB-1", "PICK")
		if s.wantOK != (err == nil) {
			t.Fatalf("%s: assign = %v, want accepted %v", s.id, err, s.wantOK)
		}
	}
}
