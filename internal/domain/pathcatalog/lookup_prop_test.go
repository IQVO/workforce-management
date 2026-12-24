package pathcatalog_test

import (
	"errors"
	"strings"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/workforce-management/internal/domain/pathcatalog"
)

func propCatalogue() *pathcatalog.Catalogue {
	return pathcatalog.New([]pathcatalog.PathDefinition{
		{Id: "PICK", MatchPrefix: "pick"},
		{Id: "PICK-FAST", MatchPrefix: "pick-fast"},
		{Id: "PACK", MatchPrefix: "pack"},
		{Id: "EMPTY", MatchPrefix: ""},
	})
}

// flipCase upper-cases the runes of s selected by mask (cycled).
func flipCase(s string, mask []bool) string {
	out := []rune(s)
	for i := range out {
		if mask[i%len(mask)] {
			out[i] = []rune(strings.ToUpper(string(out[i])))[0]
		}
	}
	return string(out)
}

// longestDeclaredPrefix is the oracle: the longest declared prefix that is id or id's family.
func longestDeclaredPrefix(id string) string {
	lower := strings.ToLower(id)
	for _, d := range []string{"pick-fast", "pick", "pack"} { // longest first
		if lower == d || strings.HasPrefix(lower, d+"-") {
			return d
		}
	}
	return ""
}

// TestLookupFamilyProp: an id equal to a prefix, or the prefix + "-" + anything, in any letter
// case, resolves to the definition with the longest matching prefix; a bare substring extension
// ("pickx") never resolves to the shorter prefix; the empty id and a declaration with an empty
// prefix never match.
func TestLookupFamilyProp(t *testing.T) {
	c := propCatalogue()
	rapid.Check(t, func(t *rapid.T) {
		prefix := rapid.SampledFrom([]string{"pick", "pick-fast", "pack"}).Draw(t, "prefix")
		mask := rapid.SliceOfN(rapid.Bool(), 1, 4).Draw(t, "case")
		suffix := rapid.StringMatching(`[a-z0-9-]{0,8}`).Draw(t, "suffix")
		id := flipCase(prefix, mask)
		if suffix != "" {
			id += "-" + suffix
		}
		got, err := c.Lookup(id)
		if err != nil {
			t.Fatalf("Lookup(%q): %v", id, err)
		}
		if want := longestDeclaredPrefix(id); !strings.EqualFold(got.MatchPrefix, want) {
			t.Fatalf("Lookup(%q) picked %q, want the longest matching prefix %q", id, got.MatchPrefix, want)
		}
		if def, err := c.Lookup(prefix + "x"); err == nil && def.MatchPrefix == prefix {
			t.Fatalf("%q matched %q without a separator", prefix+"x", prefix)
		}
		if _, err := c.Lookup(""); !errors.Is(err, pathcatalog.ErrUnknownPath) {
			t.Fatalf("the empty id must be unknown, got %v", err)
		}
	})
}

// FuzzLookupNeverPanics: any id either resolves to a declared definition or is ErrUnknownPath.
func FuzzLookupNeverPanics(f *testing.F) {
	for _, s := range []string{"", "pick", "PICK-zone-a", "pick-", "-", "pickle", "pack-fast-1", "İ", "\x00"} {
		f.Add(s)
	}
	c := propCatalogue()
	f.Fuzz(func(t *testing.T, id string) {
		def, err := c.Lookup(id)
		if err != nil {
			if !errors.Is(err, pathcatalog.ErrUnknownPath) {
				t.Fatalf("Lookup(%q) = %v, want ErrUnknownPath", id, err)
			}
			return
		}
		if def.MatchPrefix == "" {
			t.Fatalf("Lookup(%q) resolved to a definition with an empty prefix", id)
		}
	})
}
