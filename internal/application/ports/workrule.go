package ports

import (
	"context"
	"time"

	"github.com/claudioed/workforce-management/internal/domain/shared"
	"github.com/claudioed/workforce-management/internal/domain/workrule"
)

// WorkRulePolicyCopy is this context's local copy of workforce-scheduling's
// WorkRulePolicyChanged (ADR 0051): one row per site holding the longest shift
// in minutes. It is written only by the work-rule consumer and read when the
// per-shift hours cap is resolved.
type WorkRulePolicyCopy interface {
	// Find returns the stored row of site; found is false (with a nil error)
	// when none has been received for it.
	Find(ctx context.Context, site shared.SiteCode) (p workrule.Policy, found bool, err error)
	// Save stores p, joining the UnitOfWork bound to ctx when there is one, and
	// reports whether the row changed. The store enforces the version guard again
	// (a stored row is replaced only by a greater version), so a concurrent older
	// write never wins: it returns changed=false and the caller counts the
	// message as stale, not as applied.
	Save(ctx context.Context, p workrule.Policy) (changed bool, err error)
}

// WorkRuleObserver makes the policy copy and its use in the hours cap visible.
// The implementation lives in the outbound telemetry adapter; use cases and the
// consumer treat a nil value as "not observed". Nothing it receives names an
// associate or a site.
type WorkRuleObserver interface {
	// CapSource records which side decided one resolution of the hours cap:
	// "policy" (the site's copy) or "fallback" (MAX_HOURS_PER_SHIFT).
	CapSource(ctx context.Context, source string)
	// MessageHandled records the outcome of one consumed message: "applied",
	// "duplicate", "stale", "poison", or "retried" (one per failed attempt the
	// consumer will repeat).
	MessageHandled(ctx context.Context, outcome string)
	// Applied records the instant a message last changed the copy.
	Applied(ctx context.Context, at time.Time)
}
