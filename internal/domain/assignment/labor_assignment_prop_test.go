package assignment

import (
	"errors"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/workforce-management/internal/domain/shared"
)

var propBase = time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC)

// assignModel: the current path (or none) plus the ordered list of closed paths and the events
// the real aggregate must have raised.
type assignModel struct {
	active  string
	history []string
	events  []string
}

type assignHarness struct {
	sut *LaborAssignment
	m   *assignModel
	at  time.Time
}

func (h *assignHarness) tick() time.Time {
	h.at = h.at.Add(time.Duration(1+len(h.m.history)%7) * time.Minute)
	return h.at
}

func (h *assignHarness) assign(t *rapid.T) {
	path := rapid.SampledFrom([]string{"pick", "pack", "stow"}).Draw(t, "path")
	certified := rapid.Bool().Draw(t, "certified")
	err := h.sut.Assign(shared.PathId(path), certified, h.tick())
	if !certified {
		if !errors.Is(err, ErrCertificationRequired) {
			t.Fatalf("assign without certification: err = %v, want ErrCertificationRequired", err)
		}
		return // a rejected assignment changes nothing
	}
	if err != nil {
		t.Fatalf("assign: %v", err)
	}
	if h.m.active != "" {
		h.m.history = append(h.m.history, h.m.active)
		h.m.events = append(h.m.events, "LaborReassigned")
	} else {
		h.m.events = append(h.m.events, "LaborAssigned")
	}
	h.m.active = path
}

func (h *assignHarness) endActive(t *rapid.T) {
	closed, ok := h.sut.EndActive(h.tick())
	if ok != (h.m.active != "") {
		t.Fatalf("EndActive ok = %v, model active %q", ok, h.m.active)
	}
	if !ok {
		return
	}
	if string(closed.PathId) != h.m.active {
		t.Fatalf("closed interval on %q, model active %q", closed.PathId, h.m.active)
	}
	h.m.history = append(h.m.history, h.m.active)
	h.m.active = ""
}

func (h *assignHarness) check(t *rapid.T) {
	path, active := h.sut.ActivePathId()
	if active != (h.m.active != "") || string(path) != h.m.active || h.sut.IsActive() != active {
		t.Fatalf("active = (%q, %v), model %q", path, active, h.m.active)
	}
	hist := h.sut.History()
	if len(hist) != len(h.m.history) {
		t.Fatalf("history has %d intervals, model %d", len(hist), len(h.m.history))
	}
	for i, iv := range hist {
		if string(iv.PathId) != h.m.history[i] {
			t.Fatalf("history[%d] = %q, model %q", i, iv.PathId, h.m.history[i])
		}
		if iv.End == nil || iv.End.Before(iv.Start) {
			t.Fatalf("history[%d] is open or ends before it starts: %+v", i, iv)
		}
		if iv.Hours(propBase.Add(1000*time.Hour)) < 0 {
			t.Fatalf("history[%d] has negative duration", i)
		}
	}
	ev := h.sut.PullEvents()
	if len(ev) != len(h.m.events) {
		t.Fatalf("%d events, model expected %v", len(ev), h.m.events)
	}
	for i, e := range ev {
		if e.EventName() != h.m.events[i] {
			t.Fatalf("event %d = %s, model %s", i, e.EventName(), h.m.events[i])
		}
	}
	h.m.events = nil
}

// TestLaborAssignmentModelProp: against a model of "at most one active path, closed paths in
// order", Assign (certified) always leaves exactly the new path active, closing the previous one
// into history with a Reassigned event; an uncertified Assign is rejected without any change;
// EndActive closes exactly the active interval.
func TestLaborAssignmentModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		h := &assignHarness{sut: NewLaborAssignment("a-1"), m: &assignModel{}, at: propBase}
		t.Repeat(map[string]func(*rapid.T){
			"assign":    h.assign,
			"endActive": h.endActive,
			"":          h.check,
		})
	})
}
