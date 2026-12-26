package ports

import (
	"context"

	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// PathHeadcounts is what the head count sampler reads and remembers. Every
// call joins the UnitOfWork bound to ctx.
type PathHeadcounts interface {
	// LockSampling serialises sampling passes until the unit of work ends, so
	// versions grow in observation order when several replicas sample.
	LockSampling(ctx context.Context) error
	// CountByPath counts the active assignments of not-ended shifts with a
	// known site, by site and stored path id.
	CountByPath(ctx context.Context) ([]shared.PathHeadcount, error)
	// LastSampled returns the last recorded sample of every key whose last
	// sample was not empty.
	LastSampled(ctx context.Context) ([]shared.PathHeadcount, error)
	// RecordSample stores h as its key's last sample and returns the key's
	// new version, starting at 1.
	RecordSample(ctx context.Context, h shared.PathHeadcount) (int64, error)
}
