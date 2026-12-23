package qualification

import (
	"testing"

	"pgregory.net/rapid"
)

var propDays = []Day{"2026-12-01", "2026-12-02", "2026-12-10", "2026-12-20", "2026-12-21", "2027-01-05"}

func drawRecord(t *rapid.T) Record {
	r := Record{
		Key:     Key{AssociateId: "EMP-1", Name: rapid.SampledFrom([]string{"pick", "Pick", "pack"}).Draw(t, "name")},
		Version: rapid.IntRange(2, 9).Draw(t, "version"),
		Revoked: rapid.Bool().Draw(t, "revoked"),
	}
	if !r.Revoked {
		i := rapid.IntRange(0, len(propDays)-1).Draw(t, "from")
		r.ValidFrom = propDays[i]
		if rapid.Bool().Draw(t, "expires") {
			r.ValidUntil = propDays[rapid.IntRange(i, len(propDays)-1).Draw(t, "until")]
		}
	}
	return r
}

// TestSupersedesFoldConvergesProp: whatever the delivery order, folding messages
// through Supersedes leaves, per name, the record of the highest version, so a
// reordered or repeated older message (a grant behind a tombstone included)
// never rolls the copy back.
func TestSupersedesFoldConvergesProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		msgs := rapid.SliceOfN(rapid.Custom(drawRecord), 1, 14).Draw(t, "msgs")
		held := map[string]Record{}
		best := map[string]int{}
		for _, m := range msgs {
			if stored, ok := held[m.Key.Name]; !ok || m.Supersedes(stored, true) {
				held[m.Key.Name] = m
			}
			best[m.Key.Name] = max(best[m.Key.Name], m.Version)
		}
		for name, rec := range held {
			if rec.Version != best[name] {
				t.Fatalf("%s holds version %d, want the highest %d", name, rec.Version, best[name])
			}
		}
	})
}

// TestHoldsMatchesTheWindowProp: Holds is true exactly for a non-revoked record
// whose window contains the day, both ends inclusive, and Evaluate agrees with
// it on the exact name.
func TestHoldsMatchesTheWindowProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		r := drawRecord(t)
		day := rapid.SampledFrom(propDays).Draw(t, "day")
		want := !r.Revoked && r.ValidFrom <= day && (r.ValidUntil == "" || day <= r.ValidUntil)
		if got := r.Holds(day); got != want {
			t.Fatalf("Holds(%s) on %+v = %v, want %v", day, r, got, want)
		}
		if got := Evaluate([]Record{r}, r.Key.Name, day).Qualifies; got != want {
			t.Fatalf("Evaluate qualifies = %v on %+v at %s, want %v", got, r, day, want)
		}
	})
}
