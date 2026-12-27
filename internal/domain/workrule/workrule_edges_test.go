package workrule

import (
	"errors"
	"strings"
	"testing"
)

// The accepted edges of the policy, each paired with the value one step beyond it,
// so a bound that drifts by one (a < that becomes <=, a > that becomes >=) is seen
// from both sides.

func TestNewPolicySiteLengthEdges(t *testing.T) {
	cases := []struct {
		label string
		site  string
		ok    bool
	}{
		{"empty", "", false},
		{"one byte", "S", true},
		{"two bytes", "S1", true},
		{"one byte under the limit", strings.Repeat("S", MaxSiteBytes-1), true},
		{"exactly the limit", strings.Repeat("S", MaxSiteBytes), true},
		{"one byte over the limit", strings.Repeat("S", MaxSiteBytes+1), false},
	}
	for _, c := range cases {
		t.Run(c.label, func(t *testing.T) {
			p, err := NewPolicy(c.site, 480, 1)
			if c.ok {
				if err != nil || string(p.Site) != c.site {
					t.Fatalf("NewPolicy(%d bytes) = %+v, %v; want it accepted as published", len(c.site), p, err)
				}
				return
			}
			if !errors.Is(err, ErrInvalidPolicy) {
				t.Fatalf("NewPolicy(%d bytes) err = %v, want ErrInvalidPolicy", len(c.site), err)
			}
		})
	}
}

func TestNewPolicyVersionEdges(t *testing.T) {
	cases := []struct {
		label   string
		version int
		ok      bool
	}{
		{"negative", -1, false},
		{"zero", 0, false},
		{"one", 1, true},
		{"two", 2, true},
		{"one under the column", MaxVersion - 1, true},
		{"exactly the column", MaxVersion, true},
		{"one over the column", MaxVersion + 1, false},
	}
	for _, c := range cases {
		t.Run(c.label, func(t *testing.T) {
			p, err := NewPolicy("WH1", 480, c.version)
			if c.ok {
				if err != nil || p.Version != c.version {
					t.Fatalf("NewPolicy(version %d) = %+v, %v; want it accepted", c.version, p, err)
				}
				return
			}
			if !errors.Is(err, ErrInvalidPolicy) {
				t.Fatalf("NewPolicy(version %d) err = %v, want ErrInvalidPolicy", c.version, err)
			}
		})
	}
}

func TestNewPolicyMinutesEdges(t *testing.T) {
	cases := []struct {
		minutes int
		ok      bool
	}{
		{-1, false}, {0, false},
		{MinShiftMinutes - 1, false}, {MinShiftMinutes, true}, {MinShiftMinutes + 1, true},
		{MaxShiftMinutes - 1, true}, {MaxShiftMinutes, true}, {MaxShiftMinutes + 1, false},
	}
	for _, c := range cases {
		_, err := NewPolicy("WH1", c.minutes, 1)
		if c.ok != (err == nil) {
			t.Errorf("NewPolicy(minutes %d) err = %v, want accepted = %v", c.minutes, err, c.ok)
		}
		if !c.ok && !errors.Is(err, ErrInvalidPolicy) {
			t.Errorf("NewPolicy(minutes %d) err = %v, want ErrInvalidPolicy", c.minutes, err)
		}
	}
}
