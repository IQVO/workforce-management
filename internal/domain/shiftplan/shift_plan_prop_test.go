package shiftplan

import (
	"errors"
	"math"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// TestProposedHeadsProp: ProposedHeads is the smallest head count that covers the charge at the
// planned rate (heads*rate >= charge > (heads-1)*rate), and 0 for a non-positive rate.
func TestProposedHeadsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		charge := float64(rapid.IntRange(0, 100000).Draw(t, "charge"))
		rate := float64(rapid.IntRange(1, 500).Draw(t, "rate"))
		heads := ProposedHeads(charge, rate)
		if float64(heads)*rate < charge {
			t.Fatalf("%d heads at %v/h cannot cover %v", heads, rate, charge)
		}
		if heads > 0 && float64(heads-1)*rate >= charge {
			t.Fatalf("%d heads is not minimal for charge %v at %v/h", heads, charge, rate)
		}
		if heads < 0 {
			t.Fatalf("negative heads %d", heads)
		}
		if got := ProposedHeads(charge, -rate); got != 0 {
			t.Fatalf("non-positive rate gave %d heads, want 0", got)
		}
		// more demand never needs fewer heads
		if more := ProposedHeads(charge+float64(rapid.IntRange(0, 5000).Draw(t, "extra")), rate); more < heads {
			t.Fatalf("heads fell from %d to %d when charge grew", heads, more)
		}
	})
}

type commitCase struct {
	line      PathPlan
	installed int
	live      int
	hasInst   bool
}

// wantCommitErr restates the four per-line rules of CommitShiftPlan in the order the aggregate
// documents them: structural count present, heads within it, heads within live capacity, hours
// within heads * max.
func wantCommitErr(c commitCase, maxHours float64) error {
	switch {
	case !c.hasInst:
		return ErrMissingInstalledStations
	case c.line.PlannedHeads > c.installed:
		return ErrPlannedHeadsExceedInstalled
	case c.line.PlannedHeads > c.live:
		return ErrExceedsInstalledCapacity
	case c.line.PlannedHours > float64(c.line.PlannedHeads)*maxHours:
		return ErrPlannedHoursExceedCapacity
	}
	return nil
}

// TestCommitShiftPlanOneLineProp: a one-line plan is committed iff all four rules hold, with the
// first violated rule's error otherwise; a committed plan returns exactly the submitted lines and
// raises one ShiftPlanCommitted.
func TestCommitShiftPlanOneLineProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		c := commitCase{
			line: PathPlan{
				PathId:       "pick",
				PlannedHeads: rapid.IntRange(0, 12).Draw(t, "heads"),
				PlannedRate:  float64(rapid.IntRange(0, 200).Draw(t, "rate")),
				PlannedHours: float64(rapid.IntRange(0, 160).Draw(t, "hours")),
			},
			installed: rapid.IntRange(0, 12).Draw(t, "installed"),
			live:      rapid.IntRange(0, 12).Draw(t, "live"),
			hasInst:   rapid.Bool().Draw(t, "hasInstalled"),
		}
		maxHours := float64(rapid.IntRange(1, 12).Draw(t, "maxHours"))
		installed := map[shared.PathId]int{}
		if c.hasInst {
			installed["pick"] = c.installed
		}
		live := map[shared.PathId]int{}
		if rapid.Bool().Draw(t, "hasLive") {
			live["pick"] = c.live
		} else {
			c.live = 0 // a missing live entry is a ceiling of 0, never "skip"
		}
		sp, err := CommitShiftPlan("WH1", "s-1", []PathPlan{c.line}, installed, live, maxHours, time.Unix(0, 0))
		want := wantCommitErr(c, maxHours)
		if !errors.Is(err, want) || (want == nil) != (err == nil) {
			t.Fatalf("err = %v, want %v for %+v (max %v)", err, want, c, maxHours)
		}
		if err != nil {
			if sp != nil {
				t.Fatal("a rejected plan must not be returned")
			}
			return
		}
		if got := sp.Lines(); len(got) != 1 || got[0] != c.line || sp.PlannedHeadsFor("pick") != c.line.PlannedHeads || sp.PlannedHeadsFor("other") != 0 {
			t.Fatalf("committed lines %v differ from the submitted %v", got, c.line)
		}
		if ev := sp.PullEvents(); len(ev) != 1 || ev[0].EventName() != "ShiftPlanCommitted" {
			t.Fatalf("events = %v, want one ShiftPlanCommitted", ev)
		}
	})
}

// TestCommitShiftPlanEmptyRejectedProp: no lines is ErrNoPathPlans whatever the capacity maps hold.
func TestCommitShiftPlanEmptyRejectedProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.IntRange(0, 5).Draw(t, "n")
		inst := map[shared.PathId]int{}
		for i := 0; i < n; i++ {
			inst[shared.PathId(rapid.StringMatching(`[a-z]{1,4}`).Draw(t, "p"))] = rapid.IntRange(0, 9).Draw(t, "v")
		}
		if _, err := CommitShiftPlan("WH1", "s", nil, inst, inst, math.MaxFloat32, time.Unix(0, 0)); !errors.Is(err, ErrNoPathPlans) {
			t.Fatalf("err = %v, want ErrNoPathPlans", err)
		}
	})
}
