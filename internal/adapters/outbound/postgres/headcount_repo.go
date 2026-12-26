package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// headcountLockKey names the advisory lock that serialises sampling passes.
const headcountLockKey = "workforce-management:path-headcount"

// HeadcountRepo is a pgxpool-backed ports.PathHeadcounts (ADR 0049).
type HeadcountRepo struct {
	pool *pgxpool.Pool
}

// NewHeadcountRepo constructs a HeadcountRepo backed by pool.
func NewHeadcountRepo(pool *pgxpool.Pool) *HeadcountRepo {
	return &HeadcountRepo{pool: pool}
}

// LockSampling takes a transaction-scoped advisory lock; outside a unit of
// work it is released at once.
func (r *HeadcountRepo) LockSampling(ctx context.Context) error {
	_, err := querierFrom(ctx, r.pool).Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, headcountLockKey)
	return err
}

// CountByPath implements ports.PathHeadcounts.
func (r *HeadcountRepo) CountByPath(ctx context.Context) ([]shared.PathHeadcount, error) {
	return r.list(ctx, `
		SELECT a.site_code, la.active_path_id,
		       COUNT(*) FILTER (WHERE NOT a.on_break),
		       COUNT(*) FILTER (WHERE a.on_break)
		FROM labor_assignment la
		JOIN associate_shift a ON a.associate_id = la.associate_id
		WHERE la.active_path_id IS NOT NULL
		  AND a.ended = FALSE
		  AND a.site_code <> ''
		GROUP BY a.site_code, la.active_path_id
	`)
}

// LastSampled implements ports.PathHeadcounts.
func (r *HeadcountRepo) LastSampled(ctx context.Context) ([]shared.PathHeadcount, error) {
	return r.list(ctx, `
		SELECT site_code, path_id, working_heads, on_break_heads
		FROM path_headcount_version
		WHERE working_heads > 0 OR on_break_heads > 0
	`)
}

func (r *HeadcountRepo) list(ctx context.Context, query string) ([]shared.PathHeadcount, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, query)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (shared.PathHeadcount, error) {
		var h shared.PathHeadcount
		err := row.Scan(&h.SiteCode, &h.PathId, &h.Working, &h.OnBreak)
		return h, err
	})
}

// RecordSample implements ports.PathHeadcounts.
func (r *HeadcountRepo) RecordSample(ctx context.Context, h shared.PathHeadcount) (int64, error) {
	var version int64
	err := querierFrom(ctx, r.pool).QueryRow(ctx, `
		INSERT INTO path_headcount_version (site_code, path_id, version, working_heads, on_break_heads)
		VALUES ($1, $2, 1, $3, $4)
		ON CONFLICT (site_code, path_id) DO UPDATE SET
			version = path_headcount_version.version + 1,
			working_heads = EXCLUDED.working_heads,
			on_break_heads = EXCLUDED.on_break_heads
		RETURNING version
	`, string(h.SiteCode), string(h.PathId), h.Working, h.OnBreak).Scan(&version)
	return version, err
}

// Compile-time assertion that HeadcountRepo satisfies the port.
var _ ports.PathHeadcounts = (*HeadcountRepo)(nil)
