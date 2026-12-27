package workrule

import (
	"testing"

	"pgregory.net/rapid"
)

// TestResolveNeverBelowThePolicyMinimumProp: whatever the stored minutes, the
// fallback and whether a row was found, Resolve never panics and never returns
// less than the policy's own floor (60 minutes = 1 hour) when it applies the
// policy; with no usable policy it returns the fallback untouched.
func TestResolveNeverBelowThePolicyMinimumProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		minutes := rapid.OneOf(rapid.IntRange(-2000, 3000), rapid.Int()).Draw(t, "minutes")
		fallback := rapid.Float64Range(0, 100).Draw(t, "fallback")
		found := rapid.Bool().Draw(t, "found")
		p := Policy{Site: "WH1", MaxShiftMinutes: minutes, Version: 1}
		hours, source := Resolve(fallback, p, found)
		inRange := minutes >= MinShiftMinutes && minutes <= MaxShiftMinutes
		if found && inRange {
			if source != SourcePolicy || hours < float64(MinShiftMinutes)/60 || hours != float64(minutes)/60 {
				t.Fatalf("policy %d min, fallback %v: got (%v, %s)", minutes, fallback, hours, source)
			}
			return
		}
		if source != SourceFallback || hours != fallback {
			t.Fatalf("found=%v minutes=%d fallback=%v: got (%v, %s), want the fallback", found, minutes, fallback, hours, source)
		}
	})
}

// TestSupersedesFoldConvergesProp: whatever the delivery order, folding the
// versions through Supersedes leaves the highest one.
func TestSupersedesFoldConvergesProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		versions := rapid.SliceOfN(rapid.IntRange(1, 9), 1, 14).Draw(t, "versions")
		var held Policy
		found, best := false, 0
		for _, v := range versions {
			p := Policy{Site: "WH1", MaxShiftMinutes: 60 + v, Version: v}
			if p.Supersedes(held, found) {
				held, found = p, true
			}
			best = max(best, v)
		}
		if held.Version != best || held.MaxShiftMinutes != 60+best {
			t.Fatalf("held %+v, want the highest version %d", held, best)
		}
	})
}
