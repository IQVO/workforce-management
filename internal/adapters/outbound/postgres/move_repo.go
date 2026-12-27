package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/moverecommendation"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// MoveRepo is a pgxpool-backed ports.MoveRecommendations (ADR 0049).
type MoveRepo struct {
	pool *pgxpool.Pool
}

// NewMoveRepo constructs a MoveRepo backed by pool.
func NewMoveRepo(pool *pgxpool.Pool) *MoveRepo { return &MoveRepo{pool: pool} }

// LockSite takes a transaction-scoped advisory lock on the site.
func (r *MoveRepo) LockSite(ctx context.Context, site shared.SiteCode) error {
	_, err := querierFrom(ctx, r.pool).Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, "workforce-management:moves:"+string(site))
	return err
}

// SaveProjection implements ports.MoveRecommendations.
func (r *MoveRepo) SaveProjection(ctx context.Context, p moverecommendation.Projection) (bool, error) {
	tag, err := querierFrom(ctx, r.pool).Exec(ctx, `
		INSERT INTO path_projection (site_code, path_id, state, working_heads, required_heads, backlog_units,
			earliest_at_risk_cutoff, evaluated_at, version)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (site_code, path_id) DO UPDATE SET
			state = EXCLUDED.state, working_heads = EXCLUDED.working_heads, required_heads = EXCLUDED.required_heads,
			backlog_units = EXCLUDED.backlog_units, earliest_at_risk_cutoff = EXCLUDED.earliest_at_risk_cutoff,
			evaluated_at = EXCLUDED.evaluated_at, version = EXCLUDED.version
		WHERE path_projection.version < EXCLUDED.version
	`, string(p.SiteCode), string(p.PathId), p.State, p.WorkingHeads, p.RequiredHeads, p.BacklogUnits,
		p.EarliestAtRiskCutoff, p.EvaluatedAt, p.Version)
	return err == nil && tag.RowsAffected() == 1, err
}

// ListProjections implements ports.MoveRecommendations.
func (r *MoveRepo) ListProjections(ctx context.Context, site shared.SiteCode) ([]moverecommendation.Projection, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `
		SELECT site_code, path_id, state, working_heads, required_heads, backlog_units,
		       earliest_at_risk_cutoff, evaluated_at, version
		FROM path_projection WHERE site_code = $1 ORDER BY path_id
	`, string(site))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (moverecommendation.Projection, error) {
		var p moverecommendation.Projection
		err := row.Scan(&p.SiteCode, &p.PathId, &p.State, &p.WorkingHeads, &p.RequiredHeads, &p.BacklogUnits,
			&p.EarliestAtRiskCutoff, &p.EvaluatedAt, &p.Version)
		return p, err
	})
}

const selectRecommendation = `
	SELECT id, site_code, shift_id, from_path_id, to_path_id, heads, cutoff_at, created_at, expires_at, status, decided_at
	FROM move_recommendation `

func scanRecommendation(row pgx.CollectableRow) (moverecommendation.Recommendation, error) {
	var m moverecommendation.Recommendation
	err := row.Scan(&m.ID, &m.SiteCode, &m.ShiftId, &m.From, &m.To, &m.Heads, &m.CutoffAt, &m.CreatedAt,
		&m.ExpiresAt, &m.Status, &m.DecidedAt)
	return m, err
}

// List implements ports.MoveRecommendations.
func (r *MoveRepo) List(ctx context.Context, site shared.SiteCode, shiftId string, since time.Time) ([]moverecommendation.Recommendation, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx,
		selectRecommendation+`WHERE site_code = $1 AND shift_id = $2 AND expires_at > $3 ORDER BY created_at, id`,
		string(site), shiftId, since)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanRecommendation)
}

// Find implements ports.MoveRecommendations.
func (r *MoveRepo) Find(ctx context.Context, id string) (moverecommendation.Recommendation, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, selectRecommendation+`WHERE id = $1`, id)
	if err != nil {
		return moverecommendation.Recommendation{}, err
	}
	m, err := pgx.CollectExactlyOneRow(rows, scanRecommendation)
	if errors.Is(err, pgx.ErrNoRows) {
		return m, moverecommendation.ErrNotFound
	}
	return m, err
}

// Save implements ports.MoveRecommendations.
func (r *MoveRepo) Save(ctx context.Context, m moverecommendation.Recommendation) error {
	tag, err := querierFrom(ctx, r.pool).Exec(ctx, `
		INSERT INTO move_recommendation (id, site_code, shift_id, from_path_id, to_path_id, heads, cutoff_at,
			created_at, expires_at, status, decided_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (id) DO UPDATE SET status = EXCLUDED.status, decided_at = EXCLUDED.decided_at
		WHERE move_recommendation.status = 'PROPOSED'
	`, m.ID, string(m.SiteCode), m.ShiftId, string(m.From), string(m.To), m.Heads, m.CutoffAt,
		m.CreatedAt, m.ExpiresAt, string(m.Status), m.DecidedAt)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ports.ErrConcurrentModification
	}
	return nil
}

// Compile-time assertion that MoveRepo satisfies the port.
var _ ports.MoveRecommendations = (*MoveRepo)(nil)
