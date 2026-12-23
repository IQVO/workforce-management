package usecases

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/claudioed/workforce-management/internal/adapters/outbound/memory"
	"github.com/claudioed/workforce-management/internal/domain/assignment"
	"github.com/claudioed/workforce-management/internal/domain/qualification"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// recordingObserver is a ports.QualificationObserver that remembers each call.
type recordingObserver struct {
	sources    []string
	mismatches []mismatchCall
}

type mismatchCall struct {
	associate shared.AssociateId
	required  string
	held      []string
}

func (o *recordingObserver) CaseMismatch(_ context.Context, a shared.AssociateId, required string, held []string) {
	o.mismatches = append(o.mismatches, mismatchCall{a, required, held})
}
func (o *recordingObserver) GateSource(_ context.Context, source string) {
	o.sources = append(o.sources, source)
}
func (o *recordingObserver) MessageHandled(context.Context, string) {}
func (o *recordingObserver) Applied(context.Context, time.Time)     {}

type failingList struct {
	*memory.QualificationRepo
}

func (failingList) ListByAssociate(context.Context, shared.AssociateId) ([]qualification.Record, error) {
	return nil, errBoom
}

// gateFixture is an associate "assoc-1" on shift, with the clock on 2026-12-15.
type gateFixture struct {
	*fixtures
	copyRepo *memory.QualificationRepo
	observer *recordingObserver
	uc       *AssignLabor
}

func newGateFixture(t *testing.T, legacy ...shared.Certification) *gateFixture {
	t.Helper()
	f := newFixtures()
	f.clock.now = time.Date(2026, 12, 15, 8, 0, 0, 0, time.UTC)
	setupCertifiedAssociate(t, f, "assoc-1", legacy...)
	g := &gateFixture{fixtures: f, copyRepo: memory.NewQualificationRepo(), observer: &recordingObserver{}}
	g.uc = &AssignLabor{Associates: f.associates, Assignments: f.assignments, Events: f.pub, Clock: f.clock, MaxHoursPerShift: 8,
		Catalogue: testCatalogue(), Qualifications: g.copyRepo, QualificationObserver: g.observer}
	return g
}

func (g *gateFixture) hold(t *testing.T, name, from, until string, version int) {
	t.Helper()
	r, err := qualification.NewGrant("assoc-1", name, from, until, version)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.copyRepo.Save(context.Background(), r); err != nil {
		t.Fatal(err)
	}
}

func (g *gateFixture) assign(path shared.PathId) error {
	_, err := g.uc.Execute(context.Background(), "assoc-1", path)
	return err
}

func TestAssignLabor_GateUnionOfLegacyListAndCopy(t *testing.T) {
	cases := []struct {
		name       string
		legacy     []shared.Certification
		copyName   string // "" = the copy holds nothing
		wantErr    bool
		wantSource string
	}{
		{"legacy only", []shared.Certification{"pick"}, "", false, GateSourceLegacy},
		{"copy only", nil, "pick", false, GateSourceCopy},
		{"both: the copy is named", []shared.Certification{"pick"}, "pick", false, GateSourceCopy},
		{"neither", nil, "", true, GateSourceNone},
		{"copy holds another family", nil, "pack", true, GateSourceNone},
		{"legacy holds another family and the copy the right one", []shared.Certification{"pack"}, "pick", false, GateSourceCopy},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			g := newGateFixture(t, c.legacy...)
			if c.copyName != "" {
				g.hold(t, c.copyName, "2026-12-01", "2026-12-31", 2)
			}
			err := g.assign("PICK")
			if c.wantErr != errors.Is(err, assignment.ErrCertificationRequired) || (!c.wantErr && err != nil) {
				t.Fatalf("assign = %v, wantErr %v", err, c.wantErr)
			}
			if !slices.Equal(g.observer.sources, []string{c.wantSource}) {
				t.Fatalf("gate sources %v, want [%s]", g.observer.sources, c.wantSource)
			}
		})
	}
}

func TestAssignLabor_CopyWindowIsJudgedOnTheDayOfTheClock(t *testing.T) {
	cases := []struct {
		name        string
		now         time.Time
		from, until string
		qualifies   bool
	}{
		{"valid on the last day", time.Date(2026, 12, 15, 23, 59, 59, 0, time.UTC), "2026-12-01", "2026-12-15", true},
		{"expired a day before", time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC), "2026-12-01", "2026-12-15", false},
		{"valid on the first day", time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC), "2026-12-15", "2026-12-31", true},
		{"not yet valid", time.Date(2026, 12, 14, 23, 59, 59, 0, time.UTC), "2026-12-15", "2026-12-31", false},
		{"open window", time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC), "2026-12-15", "", true},
		{"the UTC day, not the zone's", time.Date(2026, 12, 15, 22, 0, 0, 0, time.FixedZone("UTC-3", -3*3600)), "2026-12-16", "2026-12-16", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			g := newGateFixture(t)
			g.clock.now = c.now
			g.hold(t, "pick", c.from, c.until, 2)
			err := g.assign("pick")
			if c.qualifies && err != nil {
				t.Fatalf("assign = %v, want it accepted", err)
			}
			if !c.qualifies && !errors.Is(err, assignment.ErrCertificationRequired) {
				t.Fatalf("assign = %v, want ErrCertificationRequired", err)
			}
		})
	}
}

func TestAssignLabor_ARevokedQualificationDoesNotQualify(t *testing.T) {
	g := newGateFixture(t)
	g.hold(t, "pick", "2026-12-01", "", 2)
	rev, _ := qualification.NewRevocation("assoc-1", "pick", 3)
	if _, err := g.copyRepo.Save(context.Background(), rev); err != nil {
		t.Fatal(err)
	}
	if err := g.assign("PICK"); !errors.Is(err, assignment.ErrCertificationRequired) {
		t.Fatalf("assign = %v, want ErrCertificationRequired", err)
	}
	if len(g.observer.mismatches) != 0 {
		t.Fatalf("a revoked exact name is not a case mismatch: %v", g.observer.mismatches)
	}
}

func TestAssignLabor_AQualificationOfAnotherAssociateDoesNotQualify(t *testing.T) {
	g := newGateFixture(t)
	other, _ := qualification.NewGrant("assoc-2", "pick", "2026-12-01", "", 2)
	if _, err := g.copyRepo.Save(context.Background(), other); err != nil {
		t.Fatal(err)
	}
	if err := g.assign("PICK"); !errors.Is(err, assignment.ErrCertificationRequired) {
		t.Fatalf("assign = %v, want ErrCertificationRequired", err)
	}
}

func TestAssignLabor_TheCatalogueFamilyPrefixIsTheRequiredName(t *testing.T) {
	for _, path := range []shared.PathId{"PICK", "pick", "pick-zone-a"} {
		g := newGateFixture(t)
		g.hold(t, "pick", "2026-12-01", "", 2)
		if err := g.assign(path); err != nil {
			t.Errorf("path %q with a copy holding pick: %v", path, err)
		}
	}
}

func TestAssignLabor_TheCopyIsCaseExact(t *testing.T) {
	g := newGateFixture(t)
	g.hold(t, "Pick", "2026-12-01", "", 2)
	for _, path := range []shared.PathId{"PICK", "pick", "pick-zone-a"} {
		if err := g.assign(path); !errors.Is(err, assignment.ErrCertificationRequired) {
			t.Fatalf("path %q with a copy holding Pick: %v, want ErrCertificationRequired", path, err)
		}
	}
	want := mismatchCall{"assoc-1", "pick", []string{"Pick"}}
	if len(g.observer.mismatches) != 3 || g.observer.mismatches[0].associate != want.associate || g.observer.mismatches[0].required != want.required || !slices.Equal(g.observer.mismatches[0].held, want.held) {
		t.Fatalf("case mismatches %+v, want three reports of %+v", g.observer.mismatches, want)
	}
	// ... and what is granted exactly beside it silences the report.
	g2 := newGateFixture(t)
	g2.hold(t, "Pick", "2026-12-01", "", 2)
	g2.hold(t, "pick", "2026-12-01", "", 3)
	if err := g2.assign("PICK"); err != nil {
		t.Fatalf("exact pick beside Pick: %v", err)
	}
	if len(g2.observer.mismatches) != 0 {
		t.Fatalf("an accepted gate reported a mismatch: %v", g2.observer.mismatches)
	}
}

func TestAssignLabor_ALegacyQualificationSurvivesAFailedCopyRead(t *testing.T) {
	g := newGateFixture(t, "pick")
	g.uc.Qualifications = failingList{g.copyRepo}
	if err := g.assign("PICK"); err != nil {
		t.Fatalf("a legacy-qualified associate must not depend on the copy: %v", err)
	}
	if !slices.Equal(g.observer.sources, []string{GateSourceLegacy}) {
		t.Fatalf("gate sources %v, want [legacy]", g.observer.sources)
	}
}

// With the legacy list qualifying, a case-only variant in the copy is still
// reported: the data to move is wrong even though nothing is refused.
func TestAssignLabor_ACaseVariantIsReportedEvenWhenTheLegacyListQualifies(t *testing.T) {
	g := newGateFixture(t, "pick")
	g.hold(t, "Pick", "2026-12-01", "", 2)
	if err := g.assign("PICK"); err != nil {
		t.Fatalf("assign = %v, want it accepted through the legacy list", err)
	}
	if len(g.observer.mismatches) != 1 || !slices.Equal(g.observer.sources, []string{GateSourceLegacy}) {
		t.Fatalf("mismatches %+v, sources %v; want one report and source legacy", g.observer.mismatches, g.observer.sources)
	}
}

func TestAssignLabor_AFailedCopyReadIsAnErrorNotARefusal(t *testing.T) {
	g := newGateFixture(t)
	g.uc.Qualifications = failingList{g.copyRepo}
	err := g.assign("PICK")
	if !errors.Is(err, errBoom) || errors.Is(err, assignment.ErrCertificationRequired) {
		t.Fatalf("assign = %v, want the read failure", err)
	}
}

func TestAssignLabor_WithoutACopyTheLegacyListDecidesAlone(t *testing.T) {
	g := newGateFixture(t)
	g.uc.Qualifications = nil
	if err := g.assign("PICK"); !errors.Is(err, assignment.ErrCertificationRequired) {
		t.Fatalf("assign = %v, want ErrCertificationRequired", err)
	}
	if !slices.Equal(g.observer.sources, []string{GateSourceNone}) {
		t.Fatalf("gate sources %v, want [none]", g.observer.sources)
	}
}

func TestAssignLabor_GateWorksWithoutAnObserver(t *testing.T) {
	g := newGateFixture(t)
	g.uc.QualificationObserver = nil
	g.hold(t, "Pick", "2026-12-01", "", 2)
	if err := g.assign("PICK"); !errors.Is(err, assignment.ErrCertificationRequired) {
		t.Fatalf("assign = %v, want ErrCertificationRequired", err)
	}
	g.hold(t, "pick", "2026-12-01", "", 3)
	if err := g.assign("PICK"); err != nil {
		t.Fatalf("assign = %v, want it accepted", err)
	}
}
