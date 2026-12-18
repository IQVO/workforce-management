package labourplan

import (
	"errors"
	"strings"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/workforce-management/internal/domain/shared"
)

func drawRequirement(t *rapid.T) Requirement {
	field := rapid.SampledFrom([]string{"", " ", "\t", "WH1", " WH1 ", "2026-11-18-day", "PICK"})
	return Requirement{
		Key:          Key{SiteCode: field.Draw(t, "site"), ShiftId: field.Draw(t, "shift"), PathId: shared.PathId(field.Draw(t, "path"))},
		PlannedHeads: rapid.IntRange(-3, 20).Draw(t, "heads"),
		Version:      rapid.IntRange(-2, 6).Draw(t, "version"),
	}
}

// TestRequirementValidateProp: Validate accepts exactly the requirements with a non-blank site,
// shift and path, non-negative heads and version >= 1; every rejection wraps ErrInvalidRequirement.
func TestRequirementValidateProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		r := drawRequirement(t)
		blank := func(s string) bool { return strings.TrimSpace(s) == "" }
		wantOK := !blank(r.Key.SiteCode) && !blank(r.Key.ShiftId) && !blank(string(r.Key.PathId)) && r.PlannedHeads >= 0 && r.Version >= 1
		err := r.Validate()
		if (err == nil) != wantOK {
			t.Fatalf("Validate(%+v) = %v, want ok=%v", r, err, wantOK)
		}
		if err != nil && !errors.Is(err, ErrInvalidRequirement) {
			t.Fatalf("rejection does not wrap ErrInvalidRequirement: %v", err)
		}
	})
}

// TestSupersedesConvergesProp: ADR 0043's version guard. Whatever the delivery order (and however
// many redeliveries), folding messages through Supersedes leaves the highest version of each key,
// so a reordered or duplicated older message never rolls the copy back.
func TestSupersedesConvergesProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.IntRange(1, 12).Draw(t, "n")
		msgs := make([]Requirement, n)
		best := 0
		for i := range msgs {
			msgs[i] = Requirement{Key: Key{SiteCode: "WH1", ShiftId: "s", PathId: "PICK"}, PlannedHeads: rapid.IntRange(0, 9).Draw(t, "heads"), Version: rapid.IntRange(1, 8).Draw(t, "v")}
			best = max(best, msgs[i].Version)
		}
		apply := func(order []int) Requirement {
			var stored Requirement
			found := false
			for _, i := range order {
				if msgs[i].Supersedes(stored, found) {
					stored, found = msgs[i], true
				}
			}
			return stored
		}
		inOrder := make([]int, n)
		for i := range inOrder {
			inOrder[i] = i
		}
		shuffled := rapid.Permutation(inOrder).Draw(t, "order")
		a, b := apply(inOrder), apply(append(shuffled, shuffled...)) // second run also redelivers everything
		if a.Version != best || b.Version != best {
			t.Fatalf("stored versions %d / %d, want the highest %d", a.Version, b.Version, best)
		}
		if r := msgs[0]; r.Supersedes(r, true) {
			t.Fatal("a redelivery of the stored version must be a no-op")
		}
	})
}
