package moverecommendation

import (
	"fmt"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// Whatever the projections, proposals never take a donor below its requirement
// or floor, never give a receiver more than it needs, and never exceed the
// eligible people.
func TestPropPlanNeverOvercommits(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		eligible := rapid.IntRange(0, 5).Draw(t, "eligible")
		paths := drawPaths(t)
		out, err := Plan(now, paths, nil, upTo(eligible))
		if err != nil {
			t.Fatal(err)
		}
		given, got := map[shared.PathId]int{}, map[shared.PathId]int{}
		for _, p := range out.Propose {
			if p.Heads < 1 || p.Heads > eligible {
				t.Fatalf("heads = %+v", p)
			}
			given[p.From] += p.Heads
			got[p.To] += p.Heads
		}
		for _, p := range paths {
			checkBounds(t, p.Projection, given[p.Projection.PathId], got[p.Projection.PathId])
		}
	})
}

func drawPaths(t *rapid.T) []Path {
	var paths []Path
	for i := range rapid.IntRange(1, 6).Draw(t, "paths") {
		id := shared.PathId(fmt.Sprintf("P%d", i))
		working, required := rapid.IntRange(0, 8).Draw(t, "working"), rapid.IntRange(0, 8).Draw(t, "required")
		if rapid.Bool().Draw(t, "atRisk") {
			paths = append(paths, risk(id, working, required, cutoff))
		} else {
			paths = append(paths, ok(id, working, required, rapid.IntRange(0, 1).Draw(t, "backlog")))
		}
	}
	return paths
}

// checkBounds: a donor gives only down to its requirement or floor, a receiver
// takes only up to its requirement.
func checkBounds(t *rapid.T, pr Projection, given, got int) {
	floor := *pr.RequiredHeads
	if pr.BacklogUnits > 0 {
		floor = max(floor, 1)
	}
	if given > 0 && (pr.State != StateOK || *pr.WorkingHeads-given < floor) {
		t.Fatalf("donor %+v gave %d", pr, given)
	}
	if got > 0 && (pr.State != StateAtRisk || *pr.WorkingHeads+got > *pr.RequiredHeads) {
		t.Fatalf("receiver %+v got %d", pr, got)
	}
}
