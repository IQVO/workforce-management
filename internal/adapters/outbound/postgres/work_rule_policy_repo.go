package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/shared"
	"github.com/claudioed/workforce-management/internal/domain/workrule"
)

// WorkRulePolicyRepo is a pgxpool-backed ports.WorkRulePolicyCopy over the
// site_work_rule_policy table (migration 000010, ADR 0051): the local copy of
// workforce-scheduling's WorkRulePolicyChanged. Every statement joins the
// UnitOfWork transaction bound to ctx when there is one, so the consumer's claim
// and this upsert commit together.
type WorkRulePolicyRepo struct {
	pool *pgxpool.Pool
}

// NewWorkRulePolicyRepo constructs a WorkRulePolicyRepo backed by pool.
func NewWorkRulePolicyRepo(pool *pgxpool.Pool) *WorkRulePolicyRepo {
	return &WorkRulePolicyRepo{pool: pool}
}

// Find loads the row of site; found is false when no row exists.
func (r *WorkRulePolicyRepo) Find(ctx context.Context, site shared.SiteCode) (workrule.Policy, bool, error) {
	p := workrule.Policy{Site: site}
	err := querierFrom(ctx, r.pool).QueryRow(ctx,
		`SELECT max_shift_minutes, version FROM site_work_rule_policy WHERE site = $1`, string(site)).
		Scan(&p.MaxShiftMinutes, &p.Version)
	if errors.Is(err, pgx.ErrNoRows) {
		return workrule.Policy{}, false, nil
	}
	if err != nil {
		return workrule.Policy{}, false, err
	}
	return p, true, nil
}

// Save upserts p. The WHERE clause is the version guard of ADR 0051 enforced in
// the store: an existing row is replaced only by a strictly greater version, so
// an equal or older write is a no-op even when two writers race past the use
// case's own check; changed is false then (no row was written). A refusal by the
// data itself (SQLSTATE class 22 or 23) wraps ports.ErrStoreRejected.
func (r *WorkRulePolicyRepo) Save(ctx context.Context, p workrule.Policy) (bool, error) {
	tag, err := querierFrom(ctx, r.pool).Exec(ctx, `
		INSERT INTO site_work_rule_policy (site, max_shift_minutes, version)
		VALUES ($1, $2, $3)
		ON CONFLICT (site) DO UPDATE SET
			max_shift_minutes = EXCLUDED.max_shift_minutes,
			version = EXCLUDED.version,
			updated_at = now()
		WHERE site_work_rule_policy.version < EXCLUDED.version
	`, string(p.Site), p.MaxShiftMinutes, p.Version)
	if err != nil {
		return false, classifyStoreError(err)
	}
	return tag.RowsAffected() > 0, nil
}

// WorkRuleConsumedEvents is the work-rule consumer's ports.ProcessedEvents claim
// over work_rule_consumed_events (one row per CloudEvents id). It joins the
// UnitOfWork bound to ctx, so a rolled-back apply also releases the claim and the
// redelivered message is applied again.
type WorkRuleConsumedEvents struct {
	pool *pgxpool.Pool
}

// NewWorkRuleConsumedEvents constructs the claim store over pool.
func NewWorkRuleConsumedEvents(pool *pgxpool.Pool) *WorkRuleConsumedEvents {
	return &WorkRuleConsumedEvents{pool: pool}
}

// MarkProcessed records eventId if absent, returning true iff this call newly
// recorded it.
func (c *WorkRuleConsumedEvents) MarkProcessed(ctx context.Context, eventId string) (bool, error) {
	tag, err := querierFrom(ctx, c.pool).Exec(ctx,
		`INSERT INTO work_rule_consumed_events (event_id) VALUES ($1) ON CONFLICT (event_id) DO NOTHING`,
		eventId)
	if err != nil {
		return false, classifyStoreError(err)
	}
	return tag.RowsAffected() > 0, nil
}

// Compile-time assertions that both satisfy their ports.
var (
	_ ports.WorkRulePolicyCopy = (*WorkRulePolicyRepo)(nil)
	_ ports.ProcessedEvents    = (*WorkRuleConsumedEvents)(nil)
)
