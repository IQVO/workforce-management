// Package workrule holds this context's local copy of one value of what
// workforce-scheduling publishes about a site's work rules (WorkRulePolicyChanged):
// the longest shift the site accepts, in minutes, and the version the producer
// gave it. workforce-scheduling owns the policy; this context only keeps the
// highest version it was told and resolves the per-shift hours cap from it,
// with the MAX_HOURS_PER_SHIFT environment limit as the fallback for a site that
// has no policy. The other four values of the event are not used here and are
// not kept. The package never reads a clock.
package workrule

import (
	"errors"
	"fmt"
	"math"
	"unicode"
	"unicode/utf8"

	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// The producer's own limits (workforce-scheduling ADR 0012): max_shift_minutes
// is 60 to 960, the ceiling of its shift calendar; a site is 1 to 64 bytes. A
// value outside them was never published by the owner, so it is malformed here
// and is never applied.
const (
	MinShiftMinutes = 60
	MaxShiftMinutes = 960
	MaxSiteBytes    = 64
	// MaxVersion is the largest version the copy stores (an INTEGER column).
	MaxVersion = math.MaxInt32
)

// The sources a resolved cap can come from, as the counter of the source used
// labels them.
const (
	// SourcePolicy: the site's policy from workforce-scheduling decided.
	SourcePolicy = "policy"
	// SourceFallback: no usable policy, the MAX_HOURS_PER_SHIFT limit decided.
	SourceFallback = "fallback"
)

// ErrInvalidPolicy marks a policy that breaks the published contract: a site
// that is not 1-64 bytes of text without a control character, a
// max_shift_minutes outside 60..960 or a version outside 1..MaxVersion. It is a
// deterministic failure: the same message can never become valid.
var ErrInvalidPolicy = errors.New("invalid work rule policy")

// Policy is one row of the copy: the longest shift of a site, in minutes, at the
// version of the producer's policy that carried it.
type Policy struct {
	Site            shared.SiteCode
	MaxShiftMinutes int
	Version         int
}

// NewPolicy builds the policy of a WorkRulePolicyChanged. The site is kept
// exactly as published: never trimmed, never case-folded.
func NewPolicy(site string, maxShiftMinutes, version int) (Policy, error) {
	p := Policy{Site: shared.SiteCode(site), MaxShiftMinutes: maxShiftMinutes, Version: version}
	return p, p.Validate()
}

// validSite is 1 to MaxSiteBytes bytes of valid UTF-8 with no control character
// and no U+FFFD (the only trace a JSON decoder leaves of a lone surrogate or a
// malformed byte), so a stored site is always what was published.
func validSite(s string) bool {
	if len(s) < 1 || len(s) > MaxSiteBytes {
		return false
	}
	for _, r := range s {
		if r == utf8.RuneError || unicode.IsControl(r) {
			return false
		}
	}
	return true
}

// validMinutes is the producer's documented range of the longest shift.
func validMinutes(m int) bool { return m >= MinShiftMinutes && m <= MaxShiftMinutes }

// Validate checks the rules this context relies on. Every failure wraps
// ErrInvalidPolicy.
func (p Policy) Validate() error {
	if !validSite(string(p.Site)) {
		return fmt.Errorf("%w: the site must be 1-%d bytes of text without a control character or U+FFFD", ErrInvalidPolicy, MaxSiteBytes)
	}
	if !validMinutes(p.MaxShiftMinutes) {
		return fmt.Errorf("%w: max_shift_minutes %d is outside %d..%d", ErrInvalidPolicy, p.MaxShiftMinutes, MinShiftMinutes, MaxShiftMinutes)
	}
	if p.Version < 1 || p.Version > MaxVersion {
		return fmt.Errorf("%w: version %d is outside 1..%d", ErrInvalidPolicy, p.Version, MaxVersion)
	}
	return nil
}

// Supersedes is the version guard: p replaces the stored row only when none
// exists yet (found is false) or p's version is greater than the stored one. An
// equal or lower version is a no-op, so a redelivered or reordered message never
// rolls the copy back.
func (p Policy) Supersedes(stored Policy, found bool) bool {
	return !found || p.Version > stored.Version
}

// CapHours is the longest shift of the policy in hours, the unit the use cases
// compare logged hours with.
func (p Policy) CapHours() float64 { return float64(p.MaxShiftMinutes) / 60 }

// Resolve picks the hours cap: the site's policy when one is held (found) and
// within the producer's documented limits, including when it is larger than the
// fallback, else the fallback exactly as configured. A stored value outside the
// limits is never applied: it is a value the owner could not have published, and
// it must not move a limit.
func Resolve(fallbackHours float64, p Policy, found bool) (hours float64, source string) {
	if found && validMinutes(p.MaxShiftMinutes) {
		return p.CapHours(), SourcePolicy
	}
	return fallbackHours, SourceFallback
}
