package associate

import (
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/workforce-management/internal/domain/shared"
)

const propMaxHours = 12.0

// shiftModelId is the identity of every model run, written as a literal (never read back).
const shiftModelId shared.AssociateId = "a-1"

var (
	propEpoch = time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC)
	certPool  = []shared.Certification{"pick", "pack", "hazmat", "stow"}
)

// shiftModel is the reference model of one AssociateShift: two flags, the hours, a certification
// set and the site, plus the events the aggregate must have raised since the last PullEvents.
type shiftModel struct {
	onBreak bool
	ended   bool
	hours   float64
	certs   map[shared.Certification]bool
	site    shared.SiteCode
	version int
	events  []shared.DomainEvent
}

// shiftView is everything the aggregate exposes through its getters.
type shiftView struct {
	OnBreak bool
	Ended   bool
	Hours   float64
	Certs   []shared.Certification
	Has     map[shared.Certification]bool
	Site    shared.SiteCode
	Id      shared.AssociateId
	Version int
}

func viewOfShift(a *AssociateShift) shiftView {
	certs := a.Certifications()
	slices.Sort(certs)
	has := map[shared.Certification]bool{}
	for _, c := range certPool {
		has[c] = a.HasCertification(c)
	}
	return shiftView{OnBreak: a.IsOnBreak(), Ended: a.Ended(), Hours: a.HoursLogged(), Certs: certs, Has: has,
		Site: a.SiteCode(), Id: a.AssociateId(), Version: a.Version()}
}

func (m *shiftModel) view() shiftView {
	certs := []shared.Certification{}
	has := map[shared.Certification]bool{}
	for _, c := range certPool {
		has[c] = m.certs[c]
		if m.certs[c] {
			certs = append(certs, c)
		}
	}
	slices.Sort(certs)
	return shiftView{OnBreak: m.onBreak, Ended: m.ended, Hours: m.hours, Certs: certs, Has: has,
		Site: m.site, Id: shiftModelId, Version: m.version}
}

// shiftHarness drives the real aggregate and the model with the same actions.
type shiftHarness struct {
	sut *AssociateShift
	m   *shiftModel
	at  time.Time
}

func (h *shiftHarness) tick() time.Time {
	h.at = h.at.Add(time.Minute)
	return h.at
}

// expect asserts the error the model predicts; on an accepted command it applies the model
// update. A refused command must change nothing, which the invariant action then checks.
func (h *shiftHarness) expect(t *rapid.T, action string, got, want error, apply func()) {
	switch {
	case want != nil && !errors.Is(got, want):
		t.Fatalf("%s: err = %v, want %v (model %+v)", action, got, want, *h.m)
	case want == nil && got != nil:
		t.Fatalf("%s: unexpected error %v (model %+v)", action, got, *h.m)
	case want == nil && apply != nil:
		apply()
	}
}

func (h *shiftHarness) certify(t *rapid.T) {
	c := rapid.SampledFrom(certPool).Draw(t, "cert")
	at := h.tick()
	var want error
	if h.m.ended {
		want = ErrShiftEnded
	}
	h.expect(t, "Certify", h.sut.Certify(c, at), want, func() {
		h.m.certs[c] = true
		h.m.events = append(h.m.events, shared.NewAssociateCertified(at, shiftModelId, c))
	})
}

func (h *shiftHarness) startBreak(t *rapid.T) {
	at := h.tick()
	var want error
	switch {
	case h.m.ended:
		want = ErrShiftEnded
	case h.m.onBreak:
		want = ErrAlreadyOnBreak
	}
	h.expect(t, "StartBreak", h.sut.StartBreak(at), want, func() {
		h.m.onBreak = true
		h.m.events = append(h.m.events, shared.NewAssociateBreakStarted(at, shiftModelId))
	})
}

func (h *shiftHarness) endBreak(t *rapid.T) {
	at := h.tick()
	var want error
	switch {
	case h.m.ended:
		want = ErrShiftEnded
	case !h.m.onBreak:
		want = ErrNotOnBreak
	}
	h.expect(t, "EndBreak", h.sut.EndBreak(at), want, func() {
		h.m.onBreak = false
		h.m.events = append(h.m.events, shared.NewAssociateBreakEnded(at, shiftModelId))
	})
}

// drawHours draws the boundary quantities explicitly (0, exactly what is left under the cap, a
// quarter-hour more than that) besides a uniform quarter-hour amount.
func (h *shiftHarness) drawHours(t *rapid.T, maxHours float64) float64 {
	left := maxHours - h.m.hours
	switch rapid.IntRange(0, 5).Draw(t, "hoursKind") {
	case 0:
		return 0
	case 5: // a negative interval: the clock went backwards since the assignment started
		return -float64(rapid.IntRange(1, 24).Draw(t, "negativeQuarterHours")) / 4
	case 1:
		return left
	case 2:
		return left + 0.25
	default:
		return float64(rapid.IntRange(0, 24).Draw(t, "quarterHours")) / 4
	}
}

func (h *shiftHarness) logHours(t *rapid.T) {
	maxHours := rapid.SampledFrom([]float64{propMaxHours, propMaxHours, propMaxHours, 6}).Draw(t, "maxHours")
	hours := h.drawHours(t, maxHours)
	var want error
	switch {
	case h.m.ended:
		want = ErrShiftEnded
	case hours < 0:
		want = ErrInvalidHours
	case h.m.hours+hours > maxHours:
		want = ErrMaxHoursExceeded
	}
	h.expect(t, "LogHours", h.sut.LogHours(hours, maxHours), want, func() { h.m.hours += hours })
}

func (h *shiftHarness) endShift(_ *rapid.T) {
	at := h.tick()
	h.sut.EndShift(at)
	if !h.m.ended {
		h.m.events = append(h.m.events, shared.NewAssociateShiftEnded(at, shiftModelId).AtSite(h.m.site))
	}
	h.m.ended = true
}

func (h *shiftHarness) setVersion(t *rapid.T) {
	v := rapid.IntRange(1, 1000).Draw(t, "version")
	h.sut.SetVersion(v)
	h.m.version = v
}

func (h *shiftHarness) canBeAssigned(t *rapid.T) {
	var want error
	switch {
	case h.m.ended:
		want = ErrShiftEnded
	case h.m.onBreak:
		want = ErrOnBreak
	}
	h.expect(t, "CanBeAssigned", h.sut.CanBeAssigned(), want, nil)
}

func (h *shiftHarness) observe(t *rapid.T) {
	if got, want := viewOfShift(h.sut), h.m.view(); !reflect.DeepEqual(got, want) {
		t.Fatalf("view = %+v, model %+v", got, want)
	}
}

// check is the invariant: the getters match the model, the hours never pass the largest cap,
// RehydrateAtSite of the exposed state is the same aggregate and raises nothing, and the pending
// events are exactly the model's (then cleared).
func (h *shiftHarness) check(t *rapid.T) {
	h.observe(t)
	if h.sut.HoursLogged() > propMaxHours {
		t.Fatalf("hours logged %v exceed the %v cap", h.sut.HoursLogged(), propMaxHours)
	}
	a := h.sut
	back := RehydrateAtSite(a.AssociateId(), a.Certifications(), a.IsOnBreak(), a.HoursLogged(), a.Ended(), a.Version(), a.SiteCode())
	if got, want := viewOfShift(back), viewOfShift(a); !reflect.DeepEqual(got, want) {
		t.Fatalf("RehydrateAtSite round trip = %+v, want %+v", got, want)
	}
	if ev := back.PullEvents(); len(ev) != 0 {
		t.Fatalf("RehydrateAtSite raised %d events", len(ev))
	}
	if ev := h.sut.PullEvents(); !reflect.DeepEqual(ev, h.m.events) {
		t.Fatalf("events = %#v, model %#v", ev, h.m.events)
	}
	h.m.events = nil
	if again := h.sut.PullEvents(); len(again) != 0 {
		t.Fatalf("PullEvents did not clear: %d left", len(again))
	}
}

func (h *shiftHarness) state() string {
	switch {
	case h.m.ended && h.m.onBreak:
		return "endedOnBreak"
	case h.m.ended:
		return "ended"
	case h.m.onBreak:
		return "onBreak"
	case h.m.hours == propMaxHours:
		return "atCap"
	default:
		return "working"
	}
}

// newShiftHarness starts a shift with drawn certifications (duplicates and none included) at a
// drawn site, through NewAssociateShift (no site) or NewAssociateShiftAtSite.
func newShiftHarness(t *rapid.T) *shiftHarness {
	initial := rapid.SliceOfN(rapid.SampledFrom(certPool), 0, 3).Draw(t, "initialCerts")
	m := &shiftModel{certs: map[shared.Certification]bool{}, version: 1}
	for _, c := range initial {
		m.certs[c] = true
	}
	h := &shiftHarness{m: m, at: propEpoch}
	if rapid.Bool().Draw(t, "legacyConstructor") {
		h.sut = NewAssociateShift(shiftModelId, initial, propEpoch)
	} else {
		m.site = rapid.SampledFrom([]shared.SiteCode{"", "SITE-1", "SITE-2"}).Draw(t, "site")
		h.sut = NewAssociateShiftAtSite(shiftModelId, initial, m.site, propEpoch)
	}
	m.events = []shared.DomainEvent{shared.NewAssociateShiftStarted(propEpoch, shiftModelId, initial).AtSite(m.site)}
	return h
}

func runAssociateShiftModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		h := newShiftHarness(t)
		cov.repeat(t, map[string]func(*rapid.T){
			"certify":       h.certify,
			"startBreak":    h.startBreak,
			"endBreak":      h.endBreak,
			"logHours":      h.logHours,
			"endShift":      h.endShift,
			"setVersion":    h.setVersion,
			"canBeAssigned": h.canBeAssigned,
			"observe":       h.observe,
		}, h.check, h.state)
	})
}

// TestAssociateShiftModelProp: any sequence of certify / break / hours / end-shift / version /
// assignability actions leaves the aggregate in the model's state; it refuses exactly the
// commands the model refuses, with the documented error and no change to state or events
// (Certify/StartBreak/EndBreak/LogHours after the end, a second StartBreak, an EndBreak off
// break, hours past the cap, including exactly a quarter-hour past it); accepted commands raise
// exactly the model's events (ending twice raises one); RehydrateAtSite round-trips.
func TestAssociateShiftModelProp(t *testing.T) {
	runAssociateShiftModel(t, nil)
}

// TestAssociateShiftModelPropCoverage: the generator runs every action and reaches the on-break,
// at-cap, ended and ended-on-break states at rapid's default 100 checks.
func TestAssociateShiftModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runAssociateShiftModel(t, cov)
	cov.require(t, "onBreak", "atCap", "ended", "endedOnBreak")
}

// TestRehydrateRoundTripProp: Rehydrate restores exactly the persisted state, raises no event, and
// keeps the version it was handed.
func TestRehydrateRoundTripProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		onBreak, ended := rapid.Bool().Draw(t, "onBreak"), rapid.Bool().Draw(t, "ended")
		hours := float64(rapid.IntRange(0, 96).Draw(t, "hours")) / 4
		version := rapid.IntRange(1, 1000).Draw(t, "version")
		site := shared.NewSiteCode(rapid.StringMatching(`[ A-Z0-9]{0,6}`).Draw(t, "site"))
		certs := rapid.SliceOfDistinct(rapid.SampledFrom([]shared.Certification{"pick", "pack", "stow"}), func(c shared.Certification) shared.Certification { return c }).Draw(t, "certs")
		a := RehydrateAtSite("a-1", certs, onBreak, hours, ended, version, site)
		if a.IsOnBreak() != onBreak || a.Ended() != ended || a.HoursLogged() != hours || a.Version() != version || a.SiteCode() != site {
			t.Fatalf("rehydrated state differs from the persisted one")
		}
		if len(a.Certifications()) != len(certs) || len(a.PullEvents()) != 0 {
			t.Fatalf("certifications %d (want %d) or events raised on rehydrate", len(a.Certifications()), len(certs))
		}
		legacy := Rehydrate("a-1", certs, onBreak, hours, ended, version)
		if legacy.SiteCode() != "" || legacy.IsOnBreak() != onBreak || legacy.Ended() != ended || legacy.HoursLogged() != hours || legacy.Version() != version {
			t.Fatalf("legacy Rehydrate differs from the persisted state or carries a site")
		}
	})
}
