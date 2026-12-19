package assignment

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/workforce-management/internal/domain/shared"
)

var propBase = time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC)

// laModelId is the identity every model run uses; it is written here as a literal and never
// read back from the aggregate, so a mutant in the getters cannot agree with itself.
const laModelId shared.AssociateId = "a-1"

// laModel is the reference model of one LaborAssignment: at most one open interval and the
// ordered list of closed ones, plus the events the aggregate must have raised since the last
// PullEvents. It is built from plain values (path, start, end) the harness drew, never from the
// aggregate's own code.
type laModel struct {
	active  *Interval
	history []Interval
	events  []shared.DomainEvent
}

// laView is everything the aggregate exposes through its getters.
type laView struct {
	Active  *Interval
	History []Interval
	Path    shared.PathId
	HasPath bool
	IsAct   bool
	Id      shared.AssociateId
	Version int
}

func viewOfAssignment(l *LaborAssignment) laView {
	v := laView{History: l.History(), Id: l.AssociateId(), Version: l.Version(), IsAct: l.IsActive()}
	if iv, ok := l.ActiveInterval(); ok {
		v.Active = &iv
	}
	v.Path, v.HasPath = l.ActivePathId()
	return v
}

func (m *laModel) view(version int) laView {
	v := laView{Id: laModelId, Version: version}
	if len(m.history) > 0 {
		v.History = append([]Interval(nil), m.history...)
	}
	if m.active != nil {
		iv := *m.active
		v.Active, v.Path, v.HasPath, v.IsAct = &iv, iv.PathId, true, true
	}
	return v
}

// close moves the model's open interval into history, ended at `at`.
func (m *laModel) close(at time.Time) Interval {
	end := at
	closed := Interval{PathId: m.active.PathId, Start: m.active.Start, End: &end}
	m.history = append(m.history, closed)
	m.active = nil
	return closed
}

type laHarness struct {
	sut     *LaborAssignment
	m       *laModel
	at      time.Time
	version int
}

// tick advances the clock by 0-90 minutes; 0 makes a zero-length interval possible.
func (h *laHarness) tick(t *rapid.T) time.Time {
	h.at = h.at.Add(time.Duration(rapid.IntRange(0, 90).Draw(t, "minutes")) * time.Minute)
	return h.at
}

func drawInitiator(t *rapid.T) shared.Initiator {
	if rapid.IntRange(0, 2).Draw(t, "agentInitiated") > 0 {
		return shared.Initiator{}
	}
	in, err := shared.NewInitiator(shared.ViaMCP, "proposal-1", "lead-7", "agent-x")
	if err != nil {
		t.Fatalf("NewInitiator: %v", err)
	}
	return in
}

func (h *laHarness) assign(t *rapid.T) {
	path := shared.PathId(rapid.SampledFrom([]string{"pick", "pack", "stow"}).Draw(t, "path"))
	certified := rapid.IntRange(0, 3).Draw(t, "certified") > 0 // 3 in 4 certified
	in := drawInitiator(t)
	at := h.tick(t)
	var err error
	if in.IsZero() && rapid.Bool().Draw(t, "plainAssign") {
		err = h.sut.Assign(path, certified, at)
	} else {
		err = h.sut.AssignBy(path, certified, at, in)
	}
	if !certified {
		// illegal: refused with the documented error; state and events are checked unchanged
		// by the invariant action.
		if !errors.Is(err, ErrCertificationRequired) {
			t.Fatalf("uncertified Assign: err = %v, want ErrCertificationRequired", err)
		}
		return
	}
	if err != nil {
		t.Fatalf("certified Assign(%q): %v", path, err)
	}
	if h.m.active != nil {
		from := h.m.active.PathId
		h.m.close(at)
		h.m.events = append(h.m.events, shared.NewLaborReassignedBy(at, laModelId, from, path, in))
	} else {
		h.m.events = append(h.m.events, shared.NewLaborAssignedBy(at, laModelId, path, in))
	}
	h.m.active = &Interval{PathId: path, Start: at}
}

func (h *laHarness) endActive(t *rapid.T) {
	at := h.tick(t)
	closed, ok := h.sut.EndActive(at)
	if h.m.active == nil {
		if ok || !reflect.DeepEqual(closed, Interval{}) {
			t.Fatalf("EndActive with nothing active = (%+v, %v), want (zero, false)", closed, ok)
		}
		return
	}
	want := h.m.close(at)
	if !ok || !reflect.DeepEqual(closed, want) {
		t.Fatalf("EndActive = (%+v, %v), want (%+v, true)", closed, ok, want)
	}
}

// observe compares every getter with the model and checks the returned history is a copy.
func (h *laHarness) observe(t *rapid.T) {
	got := viewOfAssignment(h.sut)
	if want := h.m.view(h.version); !reflect.DeepEqual(got, want) {
		t.Fatalf("view = %+v, model %+v", got, want)
	}
	if hist := h.sut.History(); len(hist) > 0 {
		hist[0].PathId = "tampered"
		if h.sut.History()[0].PathId == "tampered" {
			t.Fatalf("History() exposes the aggregate's own slice")
		}
	}
}

// check is the invariant: getters match the model, closed intervals never end before they start
// and report their own duration, Rehydrate of the exposed state is the same aggregate, and the
// pending events are exactly the model's (then cleared).
func (h *laHarness) check(t *rapid.T) {
	h.observe(t)
	for i, iv := range h.sut.History() {
		if iv.End == nil || iv.End.Before(iv.Start) {
			t.Fatalf("history[%d] is open or ends before it starts: %+v", i, iv)
		}
		if got, want := iv.Hours(h.at.Add(1000*time.Hour)), iv.End.Sub(iv.Start).Hours(); got != want {
			t.Fatalf("closed history[%d].Hours = %v, want its own duration %v", i, got, want)
		}
	}
	if iv, ok := h.sut.ActiveInterval(); ok {
		if got, want := iv.Hours(h.at.Add(time.Hour)), h.at.Add(time.Hour).Sub(iv.Start).Hours(); got != want {
			t.Fatalf("open interval Hours = %v, want %v", got, want)
		}
	}
	var active *Interval
	if iv, ok := h.sut.ActiveInterval(); ok {
		active = &iv
	}
	back := Rehydrate(h.sut.AssociateId(), active, h.sut.History(), h.sut.Version())
	if got, want := viewOfAssignment(back), viewOfAssignment(h.sut); !reflect.DeepEqual(got, want) {
		t.Fatalf("Rehydrate round trip = %+v, want %+v", got, want)
	}
	if ev := back.PullEvents(); len(ev) != 0 {
		t.Fatalf("Rehydrate raised %d events", len(ev))
	}
	if ev := h.sut.PullEvents(); !reflect.DeepEqual(ev, h.m.events) {
		t.Fatalf("events = %#v, model %#v", ev, h.m.events)
	}
	h.m.events = nil
	if again := h.sut.PullEvents(); len(again) != 0 {
		t.Fatalf("PullEvents did not clear: %d left", len(again))
	}
}

func (h *laHarness) state() string {
	switch {
	case h.m.active != nil && len(h.m.history) > 0:
		return "reassigned"
	case h.m.active != nil:
		return "active"
	case len(h.m.history) > 0:
		return "closed"
	default:
		return "empty"
	}
}

// newLaHarness starts from a fresh aggregate, or (one run in three) from a rehydrated one with
// persisted history, an open interval and a version other than 1.
func newLaHarness(t *rapid.T) *laHarness {
	h := &laHarness{m: &laModel{}, at: propBase, version: 1}
	if rapid.IntRange(0, 2).Draw(t, "fresh") > 0 {
		h.sut = NewLaborAssignment(laModelId)
		return h
	}
	h.version = rapid.IntRange(1, 50).Draw(t, "version")
	for i := range rapid.IntRange(0, 2).Draw(t, "closedIntervals") {
		start := h.at
		end := start.Add(time.Duration(30+i) * time.Minute)
		h.m.history = append(h.m.history, Interval{PathId: "pack", Start: start, End: &end})
		h.at = end
	}
	if rapid.Bool().Draw(t, "openInterval") {
		h.m.active = &Interval{PathId: "pick", Start: h.at}
	}
	var active *Interval
	if h.m.active != nil {
		iv := *h.m.active
		active = &iv
	}
	h.sut = Rehydrate(laModelId, active, h.m.history, h.version)
	return h
}

func runLaborAssignmentModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		h := newLaHarness(t)
		cov.repeat(t, map[string]func(*rapid.T){
			"assign":    h.assign,
			"endActive": h.endActive,
			"observe":   h.observe,
		}, h.check, h.state)
	})
}

// TestLaborAssignmentModelProp: against a model of "at most one open interval, closed ones in
// order", a certified Assign leaves exactly the new path open, closing the previous one at the
// same instant with a LaborReassigned (else LaborAssigned) event carrying the initiator; an
// uncertified Assign is ErrCertificationRequired and changes neither state nor events; EndActive
// returns exactly the closed interval (End set) or (zero, false); Rehydrate round-trips.
func TestLaborAssignmentModelProp(t *testing.T) {
	runLaborAssignmentModel(t, nil)
}

// TestLaborAssignmentModelPropCoverage: the generator runs every action and reaches the
// active, closed and reassigned states at rapid's default 100 checks.
func TestLaborAssignmentModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runLaborAssignmentModel(t, cov)
	cov.require(t, "active", "closed", "reassigned")
}
