// Package qualification holds this context's local copy of what
// workforce-scheduling publishes about an associate's qualifications
// (QualificationGranted and QualificationRevoked): one Record per associate and
// qualification name, the window it is valid in, and the version the producer
// gave it. workforce-scheduling owns the registry; this context only keeps the
// highest version it was told and judges the AssignLabor gate against it. The
// package never reads a clock: every question takes the day it is about.
package qualification

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// MaxIdentifierBytes bounds an associate id and a qualification name: the
// producer's own limit (workforce-scheduling ADR 0011, a CHECK on octet_length),
// kept in this context's table as well.
const MaxIdentifierBytes = 64

// MaxVersion is the largest version the copy stores (an INTEGER column).
const MaxVersion = math.MaxInt32

// ErrInvalidRecord marks a record that breaks the published contract: an
// associate or name that is not 1-64 bytes of text without a control character,
// a version outside 1..MaxVersion, a grant without a first day, an inverted
// window, or a revocation that carries a window. It is a deterministic
// failure: the same message can never become valid.
var ErrInvalidRecord = errors.New("invalid qualification record")

// Day is a calendar day, YYYY-MM-DD, with no time and no zone. The producer
// states the days of a window as the site's local date and both ends are
// inclusive. The fixed-width ISO form orders the same as the calendar, so days
// compare as strings.
type Day string

const dayLayout = "2006-01-02"

// ParseDay accepts exactly the YYYY-MM-DD spelling of a real calendar day.
func ParseDay(s string) (Day, error) {
	// time.Parse with the zero-padded layout takes exactly the fixed-width
	// spelling and refuses a day that does not exist, so what it accepts is
	// already the one canonical form.
	if _, err := time.Parse(dayLayout, s); err != nil {
		return "", fmt.Errorf("%w: %q is not a YYYY-MM-DD day", ErrInvalidRecord, s)
	}
	return Day(s), nil
}

// DayOf is the UTC calendar day of t. It is an INTERIM reading: the producer
// states the days of a window as the site's local dates, but the AssignLabor
// gate has neither the shift's date nor the site's zone yet, so it asks about
// the UTC day of its clock. The two differ by the site's offset, in hours, on
// the day a window starts or ends (ADR 0047). The gate takes the shift's local
// date from the scheduled-shift and site-zone copy later; this function then
// stops being what the gate asks.
func DayOf(t time.Time) Day { return Day(t.UTC().Format(dayLayout)) }

// Key identifies one row of the copy. Name is the qualification exactly as
// published: it is never trimmed, never case-folded and never normalised, so
// "pick", "Pick" and "PICK" are three keys (workforce-scheduling ADR 0010).
type Key struct {
	AssociateId shared.AssociateId
	Name        string
}

// Record is one row of the copy: a grant (a window) or a revocation (a
// tombstone) of one qualification, at the version of the producer's work
// profile that produced it. A revocation carries no window.
type Record struct {
	Key        Key
	ValidFrom  Day // first valid day, inclusive; empty for a revocation
	ValidUntil Day // last valid day, inclusive; empty = does not expire
	Version    int
	Revoked    bool
}

// NewGrant builds the record of a QualificationGranted. validUntil is empty
// for a qualification that does not expire.
func NewGrant(associateId, name, validFrom, validUntil string, version int) (Record, error) {
	r := Record{Key: Key{AssociateId: shared.AssociateId(associateId), Name: name}, Version: version}
	from, err := ParseDay(validFrom)
	if err != nil {
		return Record{}, err
	}
	r.ValidFrom = from
	if validUntil != "" {
		until, err := ParseDay(validUntil)
		if err != nil {
			return Record{}, err
		}
		r.ValidUntil = until
	}
	return r, r.Validate()
}

// NewRevocation builds the record of a QualificationRevoked.
func NewRevocation(associateId, name string, version int) (Record, error) {
	r := Record{Key: Key{AssociateId: shared.AssociateId(associateId), Name: name}, Version: version, Revoked: true}
	return r, r.Validate()
}

// validIdentifier is the shape of an associate id and of a qualification name:
// 1 to MaxIdentifierBytes bytes of valid UTF-8 with no control character. A
// rune that decodes to U+FFFD is refused whether the text carried that very
// character or an invalid byte (a JSON decoder turns a lone surrogate or a
// malformed byte into U+FFFD, so the stored name would no longer be what was
// published). Nothing is trimmed or folded: what passes is stored as is.
func validIdentifier(s string) bool {
	if len(s) < 1 || len(s) > MaxIdentifierBytes {
		return false
	}
	for _, r := range s {
		if r == utf8.RuneError || unicode.IsControl(r) {
			return false
		}
	}
	return true
}

// Validate checks the rules this context relies on. Every failure wraps
// ErrInvalidRecord. A name is compared and stored byte for byte, so it is
// checked for its shape only (validIdentifier), never normalised.
func (r Record) Validate() error {
	// An if chain rather than a switch: the mutation gate reads coverage per
	// block and a case line has none.
	if !validIdentifier(string(r.Key.AssociateId)) {
		return fmt.Errorf("%w: the associate id must be 1-%d bytes of text without a control character or U+FFFD", ErrInvalidRecord, MaxIdentifierBytes)
	}
	if !validIdentifier(r.Key.Name) {
		return fmt.Errorf("%w: the qualification name must be 1-%d bytes of text without a control character or U+FFFD", ErrInvalidRecord, MaxIdentifierBytes)
	}
	if r.Version < 1 || r.Version > MaxVersion {
		return fmt.Errorf("%w: version %d is outside 1..%d", ErrInvalidRecord, r.Version, MaxVersion)
	}
	if r.Revoked {
		if r.ValidFrom != "" || r.ValidUntil != "" {
			return fmt.Errorf("%w: a revocation carries no window", ErrInvalidRecord)
		}
		return nil
	}
	if r.ValidFrom == "" {
		return fmt.Errorf("%w: a grant needs its first valid day", ErrInvalidRecord)
	}
	if r.ValidUntil != "" && r.ValidUntil < r.ValidFrom {
		return fmt.Errorf("%w: the window ends on %s, before it starts on %s", ErrInvalidRecord, r.ValidUntil, r.ValidFrom)
	}
	return nil
}

// Supersedes is the version guard: r replaces the stored row only when none
// exists yet (found is false) or r's version is greater than the stored one.
// An equal or lower version is a no-op, so a redelivered or reordered message
// never rolls the copy back, and a grant older than a tombstone is refused.
func (r Record) Supersedes(stored Record, found bool) bool {
	return !found || r.Version > stored.Version
}

// Holds reports whether the record qualifies its associate on the given day:
// it is not revoked and the day lies in the window, both ends inclusive.
func (r Record) Holds(on Day) bool {
	return !r.Revoked && r.ValidFrom <= on && (r.ValidUntil == "" || on <= r.ValidUntil)
}

// Decision is the answer of the copy to "does this associate hold this
// certification on this day".
type Decision struct {
	// Qualifies is true when a non-revoked record named EXACTLY required
	// holds on the day.
	Qualifies bool
	// CaseVariants lists the names of non-revoked records that equal required
	// ignoring case but not byte for byte. They never qualify; they are
	// reported only when Qualifies is false, so an operator can see a grant
	// spelled "Pick" where the gate needs "pick".
	CaseVariants []string
}

// Evaluate judges required (the certification string the gate needs, compared
// byte for byte) against every record the copy holds for one associate.
func Evaluate(records []Record, required string, on Day) Decision {
	var d Decision
	for _, r := range records {
		if r.Revoked {
			continue
		}
		if r.Key.Name == required {
			d.Qualifies = d.Qualifies || r.Holds(on)
			continue
		}
		if strings.EqualFold(r.Key.Name, required) {
			d.CaseVariants = append(d.CaseVariants, r.Key.Name)
		}
	}
	if d.Qualifies {
		d.CaseVariants = nil
	}
	return d
}
