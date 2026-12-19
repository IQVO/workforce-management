package shiftplan

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/workforce-management/internal/domain/shared"
)

var linesPropPaths = []shared.PathId{"pick", "pack", "stow"}

// drawPlanLine draws one line whose heads and hours sit near the boundaries of the rules. A
// valid line stays inside its path's capacities (up to and including the boundary, so the
// `<=` edges are exercised); a free line draws everything uniformly and usually breaks a rule.
func drawPlanLine(t *rapid.T, i int, installed, live map[shared.PathId]int, maxHours float64, valid bool) PathPlan {
	if !valid {
		return PathPlan{
			PathId:       rapid.SampledFrom(linesPropPaths).Draw(t, "path"),
			PlannedHeads: rapid.IntRange(0, 5).Draw(t, "heads"),
			PlannedRate:  float64(rapid.IntRange(0, 50).Draw(t, "rate")),
			PlannedHours: float64(rapid.IntRange(0, 50).Draw(t, "hours")) + float64(i)/4,
		}
	}
	p := rapid.SampledFrom(linesPropPaths).Draw(t, "path")
	ceiling := min(installed[p], live[p])
	heads := rapid.IntRange(0, ceiling).Draw(t, "heads")
	hours := float64(heads) * maxHours
	if rapid.Bool().Draw(t, "belowHoursCap") {
		hours = float64(rapid.IntRange(0, int(hours)).Draw(t, "hours"))
	}
	return PathPlan{PathId: p, PlannedHeads: heads, PlannedRate: float64(rapid.IntRange(0, 50).Draw(t, "rate")), PlannedHours: hours}
}

// firstFailingLine is the reference oracle for a multi-line plan: the lines are checked in the
// order given and the first broken rule of the first broken line decides the error.
func firstFailingLine(lines []PathPlan, installed, live map[shared.PathId]int, maxHours float64) error {
	for _, l := range lines {
		inst, ok := installed[l.PathId]
		if err := wantCommitErr(commitCase{line: l, installed: inst, live: live[l.PathId], hasInst: ok}, maxHours); err != nil {
			return err
		}
	}
	return nil
}

// headsForOracle is a linear scan: the heads of the first line on the path, 0 when none.
func headsForOracle(lines []PathPlan, p shared.PathId) int {
	for i := range lines {
		if lines[i].PathId == p {
			return lines[i].PlannedHeads
		}
	}
	return 0
}

// drawCapacity leaves a path out one time in eight (missing installed count / live ceiling 0).
func drawCapacity(t *rapid.T, name string) map[shared.PathId]int {
	m := map[shared.PathId]int{}
	for _, p := range linesPropPaths {
		if rapid.IntRange(0, 7).Draw(t, name+"Present") > 0 {
			m[p] = rapid.IntRange(0, 6).Draw(t, name)
		}
	}
	return m
}

func checkCommittedPlan(t *rapid.T, sp *ShiftPlan, lines []PathPlan, at time.Time) {
	if got := sp.Lines(); !reflect.DeepEqual(got, lines) {
		t.Fatalf("Lines() = %+v, want the submitted %+v", got, lines)
	}
	for _, p := range append([]shared.PathId{"unknown"}, linesPropPaths...) {
		if got, want := sp.PlannedHeadsFor(p), headsForOracle(lines, p); got != want {
			t.Fatalf("PlannedHeadsFor(%q) = %d, want %d", p, got, want)
		}
	}
	if sp.SiteCode() != "WH1" || sp.BuildingId() != "WH1" || sp.ShiftId() != "s-1" {
		t.Fatalf("identity = (%q, %q, %q), want (WH1, WH1, s-1)", sp.SiteCode(), sp.BuildingId(), sp.ShiftId())
	}
	want := []shared.DomainEvent{shared.NewShiftPlanCommitted(at, "WH1", "s-1")}
	if ev := sp.PullEvents(); !reflect.DeepEqual(ev, want) {
		t.Fatalf("events = %#v, want %#v", ev, want)
	}
	if again := sp.PullEvents(); len(again) != 0 {
		t.Fatalf("PullEvents did not clear: %d left", len(again))
	}
	back := Rehydrate(sp.BuildingId(), sp.ShiftId(), sp.Lines())
	if !reflect.DeepEqual(back.Lines(), lines) || back.ShiftId() != "s-1" || back.SiteCode() != "WH1" || len(back.PullEvents()) != 0 {
		t.Fatalf("Rehydrate round trip differs or raised events")
	}
}

// TestCommitShiftPlanLinesProp: a plan of 1-4 lines (paths repeated, capacity entries missing)
// commits iff every line passes all four rules, else it is refused with the error of the first
// broken rule of the first broken line (reference oracle) and no plan; a committed plan keeps
// exactly the submitted lines (a copy: changing the caller's slice afterwards changes nothing),
// PlannedHeadsFor is the first matching line's heads (linear-scan oracle) or 0, it raises
// exactly one ShiftPlanCommitted for its key, and Rehydrate round-trips it.
func TestCommitShiftPlanLinesProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		installed, live := drawCapacity(t, "installed"), drawCapacity(t, "live")
		maxHours := float64(rapid.IntRange(1, 12).Draw(t, "maxHours"))
		valid := rapid.Bool().Draw(t, "validPlan")
		n := rapid.IntRange(1, 4).Draw(t, "lines")
		lines := make([]PathPlan, 0, n)
		for i := range n {
			lines = append(lines, drawPlanLine(t, i, installed, live, maxHours, valid))
		}
		at := time.Date(2026, 3, 1, 6, rapid.IntRange(0, 59).Draw(t, "minute"), 0, 0, time.UTC)
		submitted := append([]PathPlan(nil), lines...)

		sp, err := CommitShiftPlan("WH1", "s-1", submitted, installed, live, maxHours, at)
		want := firstFailingLine(lines, installed, live, maxHours)
		switch {
		case want != nil && (!errors.Is(err, want) || sp != nil):
			t.Fatalf("CommitShiftPlan = (%v, %v), want (nil, %v)", sp, err, want)
		case want == nil && err != nil:
			t.Fatalf("CommitShiftPlan refused a valid plan: %v", err)
		case want == nil:
			submitted[0].PlannedHeads = 99
			checkCommittedPlan(t, sp, lines, at)
		}
	})
}
