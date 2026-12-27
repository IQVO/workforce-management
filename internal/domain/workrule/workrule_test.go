package workrule

import (
	"errors"
	"math"
	"strings"
	"testing"
)

func TestNewPolicyAcceptsTheProducersRange(t *testing.T) {
	for _, minutes := range []int{MinShiftMinutes, 480, 600, MaxShiftMinutes} {
		p, err := NewPolicy("WH1", minutes, 1)
		if err != nil {
			t.Fatalf("minutes %d: %v", minutes, err)
		}
		if p.Site != "WH1" || p.MaxShiftMinutes != minutes || p.Version != 1 {
			t.Errorf("policy = %+v", p)
		}
	}
}

func TestNewPolicyRefusesWhatTheProducerNeverSends(t *testing.T) {
	cases := []struct {
		label   string
		site    string
		minutes int
		version int
	}{
		{"one minute under the floor", "WH1", MinShiftMinutes - 1, 1},
		{"zero minutes", "WH1", 0, 1},
		{"negative minutes", "WH1", -480, 1},
		{"one minute over the ceiling", "WH1", MaxShiftMinutes + 1, 1},
		{"a day", "WH1", 1440, 1},
		{"version zero", "WH1", 480, 0},
		{"negative version", "WH1", 480, -1},
		{"version over the column", "WH1", 480, MaxVersion + 1},
		{"empty site", "", 480, 1},
		{"site over 64 bytes", strings.Repeat("S", MaxSiteBytes+1), 480, 1},
		{"site with a control character", "WH\n1", 480, 1},
		{"site with U+FFFD", "WH\ufffd1", 480, 1},
		{"site with an invalid byte", "WH\xff1", 480, 1},
	}
	for _, c := range cases {
		t.Run(c.label, func(t *testing.T) {
			_, err := NewPolicy(c.site, c.minutes, c.version)
			if !errors.Is(err, ErrInvalidPolicy) {
				t.Fatalf("err = %v, want ErrInvalidPolicy", err)
			}
		})
	}
}

func TestNewPolicyKeepsASiteExactlyAsPublished(t *testing.T) {
	for _, site := range []string{"wh1", "WH1", "Wh-1 ", strings.Repeat("S", MaxSiteBytes), "Ünï"} {
		p, err := NewPolicy(site, 480, 2)
		if err != nil {
			t.Fatalf("site %q: %v", site, err)
		}
		if string(p.Site) != site {
			t.Errorf("site %q stored as %q: a site is never trimmed or folded", site, p.Site)
		}
	}
}

func TestSupersedesKeepsTheHighestVersion(t *testing.T) {
	stored := Policy{Site: "WH1", MaxShiftMinutes: 600, Version: 3}
	cases := []struct {
		label   string
		version int
		found   bool
		want    bool
	}{
		{"nothing stored yet", 1, false, true},
		{"a higher version", 4, true, true},
		{"the same version", 3, true, false},
		{"a lower version", 2, true, false},
	}
	for _, c := range cases {
		got := Policy{Site: "WH1", MaxShiftMinutes: 480, Version: c.version}.Supersedes(stored, c.found)
		if got != c.want {
			t.Errorf("%s: Supersedes = %v, want %v", c.label, got, c.want)
		}
	}
}

func TestCapHoursConvertsMinutesToHours(t *testing.T) {
	for minutes, want := range map[int]float64{60: 1, 90: 1.5, 480: 8, 600: 10, 960: 16} {
		if got := (Policy{Site: "WH1", MaxShiftMinutes: minutes, Version: 1}).CapHours(); got != want {
			t.Errorf("%d minutes = %v hours, want %v", minutes, got, want)
		}
	}
}

// The cap resolution table: the policy is authoritative whenever one is held,
// including when it is larger than the fallback; the fallback applies exactly as
// before when none is held.
func TestResolveTable(t *testing.T) {
	policy := func(minutes int) Policy { return Policy{Site: "WH1", MaxShiftMinutes: minutes, Version: 1} }
	cases := []struct {
		label      string
		fallback   float64
		p          Policy
		found      bool
		wantHours  float64
		wantSource string
	}{
		{"a policy below the fallback", 8, policy(360), true, 6, SourcePolicy},
		{"a policy equal to the fallback", 8, policy(480), true, 8, SourcePolicy},
		{"a policy larger than the fallback wins", 8, policy(600), true, 10, SourcePolicy},
		{"the policy ceiling over a small fallback", 1, policy(960), true, 16, SourcePolicy},
		{"no policy for the site", 8, Policy{}, false, 8, SourceFallback},
		{"no policy, an odd fallback is kept as is", 7.25, Policy{}, false, 7.25, SourceFallback},
		{"a stored value below the floor is not applied", 8, policy(0), true, 8, SourceFallback},
		{"a stored value over the ceiling is not applied", 8, policy(961), true, 8, SourceFallback},
		{"a negative stored value is not applied", 8, policy(-60), true, 8, SourceFallback},
		{"a zero fallback with no policy stays zero", 0, Policy{}, false, 0, SourceFallback},
	}
	for _, c := range cases {
		hours, source := Resolve(c.fallback, c.p, c.found)
		if hours != c.wantHours || source != c.wantSource {
			t.Errorf("%s: Resolve = (%v, %s), want (%v, %s)", c.label, hours, source, c.wantHours, c.wantSource)
		}
	}
}

func TestResolveNeverPanicsOnOddFallbacks(t *testing.T) {
	for _, fb := range []float64{math.NaN(), math.Inf(1), math.Inf(-1), -1} {
		if h, s := Resolve(fb, Policy{Site: "WH1", MaxShiftMinutes: 480, Version: 1}, true); s != SourcePolicy || h != 8 {
			t.Errorf("fallback %v with a valid policy = (%v, %s)", fb, h, s)
		}
		if h, s := Resolve(fb, Policy{}, false); s != SourceFallback || math.Float64bits(h) != math.Float64bits(fb) {
			t.Errorf("fallback %v with no policy = (%v, %s)", fb, h, s)
		}
	}
}
