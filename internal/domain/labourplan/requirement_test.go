package labourplan

import (
	"errors"
	"strings"
	"testing"
)

func validRequirement() Requirement {
	return Requirement{
		Key:              Key{SiteCode: "WH1", ShiftId: "2026-11-18-day", PathId: "PICK"},
		PlannedHeads:     4,
		RateUnitsPerHour: 120,
		Hours:            8,
		HeadsSource:      HeadsSourceForecast,
		Version:          1,
	}
}

// TestValidateAcceptsTheContractRows pins the inclusive side of every rule:
// a published row as-is, the zero-heads boundary (0 is a requirement, -1 is
// not), the first valid version (1) and key values that are merely
// surrounded by whitespace (trimmed for the check, never rewritten).
func TestValidateAcceptsTheContractRows(t *testing.T) {
	cases := map[string]func(*Requirement){
		"contract row":                 func(*Requirement) {},
		"zero heads is a requirement":  func(r *Requirement) { r.PlannedHeads = 0 },
		"version 1 is the first valid": func(r *Requirement) { r.Version = 1 },
		"key whitespace is trimmed":    func(r *Requirement) { r.Key = Key{SiteCode: " WH1 ", ShiftId: "\t2026-11-18-day\n", PathId: " PICK "} },
		"unknown heads source is kept": func(r *Requirement) { r.HeadsSource = HeadsSource("something-new") },
		"zero rate and hours are kept": func(r *Requirement) { r.RateUnitsPerHour = 0; r.Hours = 0 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			r := validRequirement()
			mutate(&r)
			if err := r.Validate(); err != nil {
				t.Fatalf("Validate = %v, want nil", err)
			}
		})
	}
}

// TestValidateRefusesEachBrokenRule pins the exclusive side of every rule:
// each refusal wraps ErrInvalidRequirement and names the rule it hit.
func TestValidateRefusesEachBrokenRule(t *testing.T) {
	cases := map[string]struct {
		mutate func(*Requirement)
		want   string
	}{
		"missing site":         {func(r *Requirement) { r.Key.SiteCode = "" }, "site, shift and path are required"},
		"blank site":           {func(r *Requirement) { r.Key.SiteCode = "   " }, "site, shift and path are required"},
		"missing shift":        {func(r *Requirement) { r.Key.ShiftId = "" }, "site, shift and path are required"},
		"blank shift":          {func(r *Requirement) { r.Key.ShiftId = "\t\n" }, "site, shift and path are required"},
		"missing path":         {func(r *Requirement) { r.Key.PathId = "" }, "site, shift and path are required"},
		"blank path":           {func(r *Requirement) { r.Key.PathId = " \t" }, "site, shift and path are required"},
		"first negative heads": {func(r *Requirement) { r.PlannedHeads = -1 }, "planned heads -1 is negative"},
		"version zero":         {func(r *Requirement) { r.Version = 0 }, "version 0 is below 1"},
		"version below zero":   {func(r *Requirement) { r.Version = -3 }, "version -3 is below 1"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			r := validRequirement()
			tc.mutate(&r)
			assertRefused(t, r, tc.want)
		})
	}
}

// TestValidateReportsTheFirstBrokenRule pins the order of the rules: when
// several are broken, the first one of the contract is the one reported
// (key completeness, then heads, then version).
func TestValidateReportsTheFirstBrokenRule(t *testing.T) {
	cases := map[string]struct {
		mutate func(*Requirement)
		want   string
	}{
		"key before heads":     {func(r *Requirement) { r.Key.SiteCode = ""; r.PlannedHeads = -1; r.Version = 0 }, "site, shift and path are required"},
		"heads before version": {func(r *Requirement) { r.PlannedHeads = -1; r.Version = 0 }, "planned heads -1 is negative"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			r := validRequirement()
			tc.mutate(&r)
			assertRefused(t, r, tc.want)
		})
	}
}

func assertRefused(t *testing.T, r Requirement, want string) {
	t.Helper()
	err := r.Validate()
	if !errors.Is(err, ErrInvalidRequirement) {
		t.Fatalf("Validate = %v, want ErrInvalidRequirement", err)
	}
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("Validate = %q, want it to name the rule %q", err, want)
	}
}

func TestSupersedesAppliesOnlyAGreaterVersion(t *testing.T) {
	stored := validRequirement()
	stored.Version = 3
	cases := []struct {
		name    string
		version int
		found   bool
		want    bool
	}{
		{"no stored row", 1, false, true},
		{"greater version", 4, true, true},
		{"equal version is a no-op", 3, true, false},
		{"lower version is a no-op", 2, true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			incoming := validRequirement()
			incoming.Version = tc.version
			if got := incoming.Supersedes(stored, tc.found); got != tc.want {
				t.Fatalf("Supersedes(v%d over v%d, found=%v) = %v, want %v", tc.version, stored.Version, tc.found, got, tc.want)
			}
		})
	}
}
