package qualification

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

func grant(t *testing.T, name, from, until string, version int) Record {
	t.Helper()
	r, err := NewGrant("EMP-1042", name, from, until, version)
	if err != nil {
		t.Fatalf("NewGrant(%q, %q, %q, %d): %v", name, from, until, version, err)
	}
	return r
}

func TestParseDayAcceptsOnlyRealCalendarDays(t *testing.T) {
	for _, ok := range []string{"2026-12-01", "2028-02-29", "0001-01-01", "9999-12-31"} {
		if got, err := ParseDay(ok); err != nil || got != Day(ok) {
			t.Errorf("ParseDay(%q) = %q, %v; want the day itself", ok, got, err)
		}
	}
	for _, bad := range []string{"", "2026-1-1", "2026-12-1", "2026-13-01", "2027-02-29", "2026-12-01T00:00:00Z", " 2026-12-01", "20261201", "2026/12/01"} {
		if got, err := ParseDay(bad); !errors.Is(err, ErrInvalidRecord) || got != "" {
			t.Errorf("ParseDay(%q) = %q, %v; want ErrInvalidRecord", bad, got, err)
		}
	}
}

func TestDayOfIsTheUTCDay(t *testing.T) {
	zone := time.FixedZone("UTC-3", -3*3600)
	cases := []struct {
		at   time.Time
		want Day
	}{
		{time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), "2026-12-01"},
		{time.Date(2026, 12, 1, 23, 59, 59, 0, time.UTC), "2026-12-01"},
		{time.Date(2026, 12, 1, 22, 0, 0, 0, zone), "2026-12-02"}, // 01:00 UTC the next day
		{time.Date(2026, 12, 2, 1, 0, 0, 0, zone), "2026-12-02"},
	}
	for _, c := range cases {
		if got := DayOf(c.at); got != c.want {
			t.Errorf("DayOf(%s) = %s, want %s", c.at, got, c.want)
		}
	}
}

func TestNewGrantAndRevocationBuildTheContractRecords(t *testing.T) {
	g, err := NewGrant("EMP-1042", "forklift", "2026-12-01", "2027-11-30", 2)
	want := Record{Key: Key{AssociateId: "EMP-1042", Name: "forklift"}, ValidFrom: "2026-12-01", ValidUntil: "2027-11-30", Version: 2}
	if err != nil || g != want {
		t.Fatalf("NewGrant = %+v, %v; want %+v", g, err, want)
	}
	open, err := NewGrant("EMP-1042", "Pick-Ünï", "2026-12-01", "", 3)
	if err != nil || open.ValidUntil != "" || open.Key.Name != "Pick-Ünï" {
		t.Fatalf("NewGrant without an end = %+v, %v; want an open window and the name untouched", open, err)
	}
	r, err := NewRevocation("EMP-1042", "Pick-Ünï", 5)
	wantRev := Record{Key: Key{AssociateId: "EMP-1042", Name: "Pick-Ünï"}, Version: 5, Revoked: true}
	if err != nil || r != wantRev {
		t.Fatalf("NewRevocation = %+v, %v; want %+v", r, err, wantRev)
	}
}

func TestNamesAreKeptByteForByte(t *testing.T) {
	for _, name := range []string{" pick", "pick ", "Pick", "PICK", "caf\u00e9", "cafe\u0301"} {
		g, err := NewGrant("a", name, "2026-12-01", "", 2)
		if err != nil || g.Key.Name != name {
			t.Errorf("NewGrant name %q = %q, %v; want it unchanged", name, g.Key.Name, err)
		}
	}
	if (Key{"a", "caf\u00e9"}) == (Key{"a", "cafe\u0301"}) {
		t.Error("the precomposed and decomposed spellings must be two keys")
	}
}

func TestRecordsThatBreakTheContractAreRefused(t *testing.T) {
	cases := map[string]func() error{
		"grant without associate":        func() error { _, err := NewGrant("", "pick", "2026-12-01", "", 2); return err },
		"grant without name":             func() error { _, err := NewGrant("a", "", "2026-12-01", "", 2); return err },
		"revocation without associate":   func() error { _, err := NewRevocation("", "pick", 2); return err },
		"revocation without name":        func() error { _, err := NewRevocation("a", "", 2); return err },
		"grant at version 0":             func() error { _, err := NewGrant("a", "pick", "2026-12-01", "", 0); return err },
		"grant at a negative version":    func() error { _, err := NewGrant("a", "pick", "2026-12-01", "", -4); return err },
		"revocation at version 0":        func() error { _, err := NewRevocation("a", "pick", 0); return err },
		"grant without a first day":      func() error { _, err := NewGrant("a", "pick", "", "", 2); return err },
		"grant with a bad first day":     func() error { _, err := NewGrant("a", "pick", "2026-02-30", "", 2); return err },
		"grant with a bad last day":      func() error { _, err := NewGrant("a", "pick", "2026-12-01", "tomorrow", 2); return err },
		"window ending before it starts": func() error { _, err := NewGrant("a", "pick", "2026-12-02", "2026-12-01", 2); return err },
		"revocation holding a start": func() error {
			return Record{Key: Key{"a", "pick"}, Version: 2, Revoked: true, ValidFrom: "2026-12-01"}.Validate()
		},
		"revocation holding an end": func() error {
			return Record{Key: Key{"a", "pick"}, Version: 2, Revoked: true, ValidUntil: "2026-12-01"}.Validate()
		},
	}
	for name, build := range cases {
		if err := build(); !errors.Is(err, ErrInvalidRecord) {
			t.Errorf("%s: err = %v, want ErrInvalidRecord", name, err)
		}
	}
}

func TestWindowEndingTheDayItStartsIsValidAndVersionOneIsTheFirstValid(t *testing.T) {
	if _, err := NewGrant("a", "pick", "2026-12-01", "2026-12-01", 1); err != nil {
		t.Fatalf("a one-day window at version 1 must be valid: %v", err)
	}
}

func TestSupersedesIsTheVersionGuard(t *testing.T) {
	stored := grant(t, "pick", "2026-12-01", "", 5)
	cases := []struct {
		name  string
		in    Record
		found bool
		want  bool
	}{
		{"nothing stored", grant(t, "pick", "2026-12-01", "", 2), false, true},
		{"higher version", grant(t, "pick", "2026-12-01", "", 6), true, true},
		{"equal version", grant(t, "pick", "2026-12-02", "", 5), true, false},
		{"lower version", grant(t, "pick", "2026-12-02", "", 4), true, false},
	}
	for _, c := range cases {
		if got := c.in.Supersedes(stored, c.found); got != c.want {
			t.Errorf("%s: Supersedes = %v, want %v", c.name, got, c.want)
		}
	}
	rev, _ := NewRevocation("EMP-1042", "pick", 5)
	if grant(t, "pick", "2026-12-01", "", 4).Supersedes(rev, true) {
		t.Error("a grant older than a tombstone must be refused")
	}
	if grant(t, "pick", "2026-12-01", "", 5).Supersedes(rev, true) {
		t.Error("a grant at the tombstone's own version must be refused")
	}
	if !grant(t, "pick", "2026-12-01", "", 6).Supersedes(rev, true) {
		t.Error("a grant newer than a tombstone must be accepted")
	}
}

func TestHoldsWindowBoundariesAreInclusive(t *testing.T) {
	r := grant(t, "pick", "2026-12-10", "2026-12-20", 2)
	cases := map[Day]bool{
		"2026-12-09": false, // the day before it starts
		"2026-12-10": true,  // first day
		"2026-12-15": true,
		"2026-12-20": true,  // last day
		"2026-12-21": false, // the day after it ends
	}
	for day, want := range cases {
		if got := r.Holds(day); got != want {
			t.Errorf("Holds(%s) = %v, want %v", day, got, want)
		}
	}
}

func TestHoldsWithoutAnEndNeverExpiresAndARevocationNeverHolds(t *testing.T) {
	open := grant(t, "pick", "2026-12-10", "", 2)
	if open.Holds("2026-12-09") || !open.Holds("2026-12-10") || !open.Holds("9999-12-31") {
		t.Error("an open window holds from its first day on, forever")
	}
	rev, _ := NewRevocation("EMP-1042", "pick", 3)
	if rev.Holds("2026-12-10") {
		t.Error("a revocation never holds")
	}
	revWithWindow := Record{Key: Key{"a", "pick"}, ValidFrom: "2026-01-01", Version: 2, Revoked: true}
	if revWithWindow.Holds("2026-12-10") {
		t.Error("the revoked flag wins over any window")
	}
}

func TestEvaluateIsCaseExactAndReportsCaseVariants(t *testing.T) {
	day := Day("2026-12-15")
	pick := grant(t, "pick", "2026-12-01", "2026-12-31", 2)
	upper := grant(t, "Pick", "2026-12-01", "2026-12-31", 3)
	cases := []struct {
		name         string
		records      []Record
		required     string
		wantQualify  bool
		wantVariants []string
	}{
		{"exact name qualifies", []Record{pick}, "pick", true, nil},
		{"Pick does not satisfy pick", []Record{upper}, "pick", false, []string{"Pick"}},
		{"pick does not satisfy Pick", []Record{pick}, "Pick", false, []string{"pick"}},
		{"an exact hit hides the variants", []Record{upper, pick}, "pick", true, nil},
		{"two variants are both reported", []Record{upper, grant(t, "PICK", "2026-12-01", "", 4)}, "pick", false, []string{"Pick", "PICK"}},
		{"another name is neither", []Record{grant(t, "pack", "2026-12-01", "", 2)}, "pick", false, nil},
		{"prefix is not equal", []Record{grant(t, "pick-zone-a", "2026-12-01", "", 2)}, "pick", false, nil},
		{"nothing held", nil, "pick", false, nil},
		{"exact but expired does not qualify and is not a variant", []Record{grant(t, "pick", "2026-11-01", "2026-12-14", 2)}, "pick", false, nil},
		{"exact but not yet valid", []Record{grant(t, "pick", "2026-12-16", "", 2)}, "pick", false, nil},
		{"a case variant that would hold, beside an expired exact one", []Record{grant(t, "pick", "2026-11-01", "2026-12-14", 2), upper}, "pick", false, []string{"Pick"}},
		{"unicode case folds are variants", []Record{grant(t, "pick-ünï", "2026-12-01", "", 2)}, "Pick-Ünï", false, []string{"pick-ünï"}},
	}
	for _, c := range cases {
		got := Evaluate(c.records, c.required, day)
		if got.Qualifies != c.wantQualify || !slices.Equal(got.CaseVariants, c.wantVariants) {
			t.Errorf("%s: Evaluate = %+v, want qualifies %v variants %v", c.name, got, c.wantQualify, c.wantVariants)
		}
	}
}

func TestEvaluateIgnoresRevokedRecords(t *testing.T) {
	rev, _ := NewRevocation("EMP-1042", "pick", 5)
	revUpper, _ := NewRevocation("EMP-1042", "Pick", 6)
	got := Evaluate([]Record{rev, revUpper}, "pick", "2026-12-15")
	if got.Qualifies || len(got.CaseVariants) != 0 {
		t.Fatalf("Evaluate over revocations = %+v, want nothing", got)
	}
}

// The copy never holds two rows of one name, but Evaluate is a pure function over
// a slice: any exact-name record that holds qualifies, whatever its neighbours say.
func TestEvaluateAnExactRecordThatHoldsQualifiesWhateverFollowsIt(t *testing.T) {
	holds := grant(t, "pick", "2026-12-01", "2026-12-31", 4)
	expired := grant(t, "pick", "2026-01-01", "2026-01-31", 2)
	for _, records := range [][]Record{{holds, expired}, {expired, holds}} {
		if got := Evaluate(records, "pick", "2026-12-15"); !got.Qualifies {
			t.Fatalf("Evaluate(%v) = %+v, want it to qualify", records, got)
		}
	}
}

// shapes lists what a name and an associate id may and may not be: 1-64 bytes
// of text, no control character, nothing that decodes to U+FFFD. The bound is
// in BYTES (the producer's CHECK on octet_length), not runes.
var identifierShapes = []struct {
	label string
	value string
	ok    bool
}{
	{"one byte", "p", true},
	{"64 ASCII bytes", strings.Repeat("a", 64), true},
	{"65 ASCII bytes", strings.Repeat("a", 65), false},
	{"empty", "", false},
	{"64 bytes of 2-byte runes", strings.Repeat("é", 32), true},
	{"66 bytes in 33 runes", strings.Repeat("é", 33), false},
	{"non-ASCII text", "Pick-Ünï", true},
	{"NFD text is its own name", "cafe\u0301", true},
	{"space is text", " pick", true},
	{"NUL", "fork\x00lift", false},
	{"TAB", "fork\tlift", false},
	{"newline", "fork\nlift", false},
	{"DEL", "fork\x7flift", false},
	{"C1 control NEL", "fork\u0085lift", false},
	{"U+FFFD itself", "fork\ufffdlift", false},
	{"a malformed byte", "fork\xfflift", false},
	{"a truncated multi-byte rune", "fork\xc3", false},
}

func TestNamesAndAssociatesHaveTheProducersShape(t *testing.T) {
	for _, s := range identifierShapes {
		_, nameErr := NewGrant("EMP-1", s.value, "2026-12-01", "", 2)
		_, revokeErr := NewRevocation("EMP-1", s.value, 2)
		_, assocErr := NewGrant(s.value, "pick", "2026-12-01", "", 2)
		_, assocRevokeErr := NewRevocation(s.value, "pick", 2)
		for what, err := range map[string]error{"name in a grant": nameErr, "name in a revocation": revokeErr, "associate in a grant": assocErr, "associate in a revocation": assocRevokeErr} {
			if s.ok && err != nil {
				t.Errorf("%s as %s: err = %v, want accepted", s.label, what, err)
			}
			if !s.ok && !errors.Is(err, ErrInvalidRecord) {
				t.Errorf("%s as %s: err = %v, want ErrInvalidRecord", s.label, what, err)
			}
		}
	}
}

func TestAnAcceptedNameIsKeptByteForByte(t *testing.T) {
	for _, s := range identifierShapes {
		if !s.ok {
			continue
		}
		r, err := NewGrant("EMP-1", s.value, "2026-12-01", "", 2)
		if err != nil || r.Key.Name != s.value {
			t.Errorf("%s: name %q, err %v; want it unchanged", s.label, r.Key.Name, err)
		}
	}
}

func TestTheLargestVersionTheColumnHoldsIsTheLastValidOne(t *testing.T) {
	if _, err := NewGrant("EMP-1", "pick", "2026-12-01", "", MaxVersion); err != nil {
		t.Errorf("version %d refused: %v", MaxVersion, err)
	}
	if _, err := NewRevocation("EMP-1", "pick", MaxVersion+1); !errors.Is(err, ErrInvalidRecord) {
		t.Errorf("version %d: err = %v, want ErrInvalidRecord", MaxVersion+1, err)
	}
}
