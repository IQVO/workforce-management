package shared

import (
	"errors"
	"strings"
	"testing"
	"unicode/utf8"

	"pgregory.net/rapid"
)

func siteInput() *rapid.Generator[string] {
	return rapid.OneOf(
		rapid.SampledFrom([]string{"", " ", "\t\n", "WH1", " WH1 ", "WH2", "bldg-1"}),
		rapid.StringMatching(`[ A-Za-z0-9-]{0,6}`),
	)
}

// wantSiteKey restates ResolveSiteKey: the trimmed canonical siteCode, else the trimmed buildingId.
func wantSiteKey(site, building string) (string, error) {
	s, b := strings.TrimSpace(site), strings.TrimSpace(building)
	switch {
	case s == "" && b == "":
		return "", ErrMissingSiteKey
	case s != "" && b != "" && s != b:
		return "", ErrConflictingSiteAndBuilding
	case s == "":
		return b, nil
	}
	return s, nil
}

// TestResolveSiteKeyProp: the plan key is the trimmed canonical siteCode, else the trimmed
// buildingId; neither is ErrMissingSiteKey; two different non-blank values are
// ErrConflictingSiteAndBuilding; a resolved key is never blank and resolving it again changes nothing.
func TestResolveSiteKeyProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		site, building := siteInput().Draw(t, "site"), siteInput().Draw(t, "building")
		want, wantErr := wantSiteKey(site, building)
		got, err := ResolveSiteKey(site, building)
		if !errors.Is(err, wantErr) || got != want {
			t.Fatalf("ResolveSiteKey(%q, %q) = %q, %v; want %q, %v", site, building, got, err, want, wantErr)
		}
		if err != nil {
			return
		}
		if got == "" || got != strings.TrimSpace(got) {
			t.Fatalf("resolved key %q is blank or untrimmed", got)
		}
		if again, err := ResolveSiteKey(got, ""); err != nil || again != got {
			t.Fatalf("not idempotent: %q -> %q (%v)", got, again, err)
		}
	})
}

// TestResolveGapLookupProp: a building id, when present, is always the plan key and the siteCode
// only scopes the associates; with no building the siteCode is both; neither is
// ErrMissingSiteKey. The scope is always a trimmed SiteCode.
func TestResolveGapLookupProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		site, building := siteInput().Draw(t, "site"), siteInput().Draw(t, "building")
		key, scope, err := ResolveGapLookup(site, building)
		b, want := strings.TrimSpace(building), NewSiteCode(site)
		if b == "" && want.IsUnscoped() {
			if !errors.Is(err, ErrMissingSiteKey) || key != "" || scope != "" {
				t.Fatalf("got (%q, %q, %v), want ErrMissingSiteKey", key, scope, err)
			}
			return
		}
		wantKey := b
		if wantKey == "" {
			wantKey = string(want)
		}
		if err != nil || key != wantKey || scope != want {
			t.Fatalf("ResolveGapLookup(%q, %q) = (%q, %q, %v), want (%q, %q)", site, building, key, scope, err, wantKey, want)
		}
	})
}

// TestNewSiteCodeProp: NewSiteCode is the trimmed input, idempotent, and unscoped exactly when blank.
func TestNewSiteCodeProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		v := rapid.String().Draw(t, "v")
		c := NewSiteCode(v)
		if string(c) != strings.TrimSpace(v) || NewSiteCode(string(c)) != c || c.IsUnscoped() != (strings.TrimSpace(v) == "") {
			t.Fatalf("NewSiteCode(%q) = %q", v, c)
		}
	})
}

// TestIdentityConstructorsProp: every id/certification constructor accepts exactly the non-empty
// strings and returns them unchanged (Parse(String(x)) == x).
func TestIdentityConstructorsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		v := rapid.OneOf(rapid.Just(""), rapid.String()).Draw(t, "v")
		a, aerr := NewAssociateId(v)
		p, perr := NewPathId(v)
		c, cerr := NewCertification(v)
		if v == "" {
			if !errors.Is(aerr, ErrEmptyAssociateId) || !errors.Is(perr, ErrEmptyPathId) || !errors.Is(cerr, ErrEmptyCertification) {
				t.Fatalf("empty accepted: %v %v %v", aerr, perr, cerr)
			}
			return
		}
		if aerr != nil || perr != nil || cerr != nil || string(a) != v || string(p) != v || string(c) != v {
			t.Fatalf("%q did not round-trip: %q %q %q (%v %v %v)", v, a, p, c, aerr, perr, cerr)
		}
	})
}

// TestNewInitiatorProp: only mcp and a2a are valid surfaces; a field of up to 128 characters
// (counted in runes, after trimming) is kept trimmed, a longer one is ErrInvalidInitiator; an
// initiator with every field blank is still non-zero (it carries via).
func TestNewInitiatorProp(t *testing.T) {
	field := rapid.OneOf(
		rapid.SampledFrom([]string{"", " ", " p-1 ", "ops"}),
		rapid.StringN(0, 140, -1),
		// around the 128-character limit, counted in runes: multi-byte characters must not shift it
		rapid.Map(rapid.IntRange(126, 130), func(n int) string { return strings.Repeat("é", n) }),
		rapid.Map(rapid.IntRange(126, 130), func(n int) string { return " " + strings.Repeat("a", n) + " " }),
	)
	rapid.Check(t, func(t *rapid.T) {
		via := rapid.SampledFrom([]Via{ViaMCP, ViaA2A, "", "http", "MCP"}).Draw(t, "via")
		fs := [3]string{field.Draw(t, "proposal"), field.Draw(t, "approver"), field.Draw(t, "agent")}
		got, err := NewInitiator(via, fs[0], fs[1], fs[2])
		tooLong := false
		for _, f := range fs {
			tooLong = tooLong || utf8.RuneCountInString(strings.TrimSpace(f)) > MaxInitiatorFieldLen
		}
		if (via != ViaMCP && via != ViaA2A) || tooLong {
			if !errors.Is(err, ErrInvalidInitiator) || !got.IsZero() {
				t.Fatalf("NewInitiator(%q, %q) = %+v, %v; want ErrInvalidInitiator", via, fs, got, err)
			}
			return
		}
		if err != nil || got.IsZero() || got.Via() != via ||
			got.ProposalID() != strings.TrimSpace(fs[0]) || got.ApprovedBy() != strings.TrimSpace(fs[1]) || got.AgentID() != strings.TrimSpace(fs[2]) {
			t.Fatalf("NewInitiator(%q, %q) = %+v, %v", via, fs, got, err)
		}
	})
}

// FuzzResolveSiteKey: any pair of strings resolves to a trimmed non-blank key or one of the two
// documented errors, never a panic.
func FuzzResolveSiteKey(f *testing.F) {
	f.Add("WH1", "")
	f.Add("", " bldg-1 ")
	f.Add("WH1", "WH2")
	f.Add("\u0085", "\u00a0")
	f.Fuzz(func(t *testing.T, site, building string) {
		key, err := ResolveSiteKey(site, building)
		if err != nil {
			if !errors.Is(err, ErrMissingSiteKey) && !errors.Is(err, ErrConflictingSiteAndBuilding) {
				t.Fatalf("unexpected error %v", err)
			}
			return
		}
		if key == "" || key != strings.TrimSpace(key) {
			t.Fatalf("ResolveSiteKey(%q, %q) = %q", site, building, key)
		}
	})
}

// FuzzParsePathSiteKey: a path site key is used exactly as given; only the empty string is refused.
func FuzzParsePathSiteKey(f *testing.F) {
	f.Add("WH1")
	f.Add("")
	f.Add("\u0085")
	f.Fuzz(func(t *testing.T, raw string) {
		got, err := ParsePathSiteKey(raw)
		if (raw == "") != (err != nil) || (err == nil && got != raw) {
			t.Fatalf("ParsePathSiteKey(%q) = %q, %v", raw, got, err)
		}
	})
}
