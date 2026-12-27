package usecases

import (
	"context"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/shared"
	"github.com/claudioed/workforce-management/internal/domain/workrule"
)

// WorkRuleCap resolves the per-shift hours cap of a site (ADR 0051): the site's
// policy from workforce-scheduling when this context holds one, else the
// fallback the caller passes (the MAX_HOURS_PER_SHIFT environment limit, exactly
// as before). The policy is authoritative when present, including when it is
// larger than the fallback. A nil *WorkRuleCap, or one with no Policies, always
// answers the fallback, which is the configuration before this record.
type WorkRuleCap struct {
	Policies ports.WorkRulePolicyCopy
	// Observer counts which side decided each resolution. Optional.
	Observer ports.WorkRuleObserver
}

// Hours is the cap, in hours, for site. An empty site (an associate whose roster
// row names none) can only ever use the fallback and reads nothing. A failed
// read of the copy is returned, never turned into the fallback: the cap is a
// limit, and answering with a different one would be a silent decision.
func (c *WorkRuleCap) Hours(ctx context.Context, site shared.SiteCode, fallbackHours float64) (float64, error) {
	if c == nil || c.Policies == nil || site == "" {
		c.observe(ctx, workrule.SourceFallback)
		return fallbackHours, nil
	}
	p, found, err := c.Policies.Find(ctx, site)
	if err != nil {
		return 0, err
	}
	hours, source := workrule.Resolve(fallbackHours, p, found)
	c.observe(ctx, source)
	return hours, nil
}

// observe counts source when an observer is wired; safe on a nil receiver.
func (c *WorkRuleCap) observe(ctx context.Context, source string) {
	if c != nil && c.Observer != nil {
		c.Observer.CapSource(ctx, source)
	}
}
