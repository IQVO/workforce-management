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
	sources     []string
	mismatches  []mismatchCall
	readFailed  []error
	readFailedA []shared.AssociateId
}

type mismatchCall struct {
	associate shared.AssociateId
	required  string
	held      []string
}

func (o *recordingObserver) CaseMismatch(_ context.Context, a shared.AssociateId, required string, held []string) {
	o.mismatches = append(o.mismatches, mismatchCall{a, required, held})
}
func (o *recordingObserver) CopyReadFailed(_ context.Context, a shared.AssociateId, err error) {
	o.readFailed = append(o.readFailed, err)
	o.readFailedA = append(o.readFailedA, a)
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
	// The decision stands, but the broken copy is not silent: the observer is told.
	if len(g.observer.readFailed) != 1 || !errors.Is(g.observer.readFailed[0], errBoom) || g.observer.readFailedA[0] != "assoc-1" {
		t.Fatalf("read failures reported %v for %v, want one errBoom for assoc-1", g.observer.readFailed, g.observer.readFailedA)
	}
}

// A healthy copy, or a failed read that refuses the assignment as an error,
// reports no swallowed failure: the report exists only for the decision that
// went on without the copy.
func TestAssignLabor_NoSwallowedReadFailureIsReportedWhenNothingWasSwallowed(t *testing.T) {
	g := newGateFixture(t, "pick")
	if err := g.assign("PICK"); err != nil {
		t.Fatal(err)
	}
	failed := newGateFixture(t)
	failed.uc.Qualifications = failingList{failed.copyRepo}
	if err := failed.assign("PICK"); !errors.Is(err, errBoom) {
		t.Fatalf("assign = %v, want the read failure", err)
	}
	if len(g.observer.readFailed) != 0 || len(failed.observer.readFailed) != 0 {
		t.Fatalf("reported %v and %v, want no swallowed failure", g.observer.readFailed, failed.observer.readFailed)
	}
}

func TestAssignLabor_ASwallowedReadFailureNeedsNoObserver(t *testing.T) {
	g := newGateFixture(t, "pick")
	g.uc.Qualifications = failingList{g.copyRepo}
	g.uc.QualificationObserver = nil
	if err := g.assign("PICK"); err != nil {
		t.Fatalf("assign = %v, want it accepted through the legacy list", err)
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

// The gate judges the UTC day of the clock: an INTERIM limit. AssignLabor has
// neither the shift's date nor the site's zone yet, while the producer states
// the days of a window as the site's local dates. These rows pin what the
// interim gate answers where the UTC day and the local day of one instant
// differ, and what a site-local reading would answer. When the gate takes the
// shift's local date from the scheduled-shift and site-zone copy, the two rows
// whose columns disagree change on purpose and this test changes with them.
//
// The error is bounded by the site's offset from UTC, in hours, on the day a
// window starts or ends, and goes both ways: a window that starts on the local
// day is refused for the first hours of that day in a zone ahead of UTC (a
// refusal), and a window that ended on the local day is refused for its last
// hours in a zone behind UTC (a refusal); at the other end of each window the
// same offset accepts an associate whose window has not begun locally (a
// grant) or still honours one that ended locally (a grant).
func TestAssignLabor_InterimUTCDayAgainstTheSiteLocalDay(t *testing.T) {
	plus13 := time.FixedZone("UTC+13", 13*3600)
	minus10 := time.FixedZone("UTC-10", -10*3600)
	minus3 := time.FixedZone("UTC-3", -3*3600)
	cases := []struct {
		label          string
		now            time.Time
		from, until    string
		gateQualifies  bool // the interim answer: the window against the UTC day of now
		localQualifies bool // what the site-local day would say
	}{
		// 00:30 on the 24th at UTC+13 is the 23rd in UTC: the window that starts on the 24th is not open yet for the gate.
		{"UTC+13 00:30, first local day", time.Date(2026, 12, 24, 0, 30, 0, 0, plus13), "2026-12-24", "", false, true},
		// 23:30 on the 23rd at UTC-10 is the 24th in UTC: the window that ends on the 23rd has ended for the gate.
		{"UTC-10 23:30, last local day", time.Date(2026, 12, 23, 23, 30, 0, 0, minus10), "2026-12-01", "2026-12-23", false, true},
		// The same day both ways: no disagreement.
		{"UTC+13 23:30, last day in both", time.Date(2026, 12, 24, 23, 30, 0, 0, plus13), "2026-12-01", "2026-12-24", true, true},
		{"UTC-10 00:30, first day in both", time.Date(2026, 12, 24, 0, 30, 0, 0, minus10), "2026-12-24", "", true, true},
		// The fleet's own zone: the last three hours of the last valid day are refused...
		{"UTC-3 21:30, last local day", time.Date(2026, 12, 23, 21, 30, 0, 0, minus3), "2026-12-01", "2026-12-23", false, true},
		// ...and a window starting tomorrow is honoured from 21:00 the evening before (a grant).
		{"UTC-3 21:30, window starts tomorrow", time.Date(2026, 12, 23, 21, 30, 0, 0, minus3), "2026-12-24", "", true, false},
		// Ahead of UTC the other way round: a window that ended yesterday locally still holds in the first hours of today (a grant).
		{"UTC+13 00:30, window ended yesterday locally", time.Date(2026, 12, 24, 0, 30, 0, 0, plus13), "2026-12-01", "2026-12-23", true, false},
	}
	for _, c := range cases {
		t.Run(c.label, func(t *testing.T) {
			g := newGateFixture(t)
			g.clock.now = c.now
			g.hold(t, "pick", c.from, c.until, 1)
			err := g.assign("PICK")
			if got := err == nil; got != c.gateQualifies {
				t.Fatalf("the interim gate at %s (UTC %s) over [%s, %s] qualified = %v, want %v", c.now.Format(time.RFC3339), c.now.UTC().Format(time.RFC3339), c.from, c.until, got, c.gateQualifies)
			}
			// The site-local reading of the same instant, for the record: the two
			// differ exactly on the rows this interim limit gets wrong.
			local := qualification.Record{ValidFrom: qualification.Day(c.from), ValidUntil: qualification.Day(c.until)}.Holds(qualification.Day(c.now.Format("2006-01-02")))
			if local != c.localQualifies {
				t.Fatalf("the row's own site-local column is wrong: Holds(%s) = %v, row says %v", c.now.Format("2006-01-02"), local, c.localQualifies)
			}
		})
	}
}
