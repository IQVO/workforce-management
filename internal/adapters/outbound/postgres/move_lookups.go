package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/shared"
	"github.com/claudioed/workforce-management/internal/domain/shiftplan"
)

// LatestForSite implements ports.CurrentShiftPlans. Plans committed before
// migration 000009 have no commit time and are never current.
func (r *ShiftPlanRepo) LatestForSite(ctx context.Context, buildingId string) (*shiftplan.ShiftPlan, error) {
	var shiftId string
	err := querierFrom(ctx, r.pool).QueryRow(ctx, `
		SELECT shift_id FROM shift_plan
		WHERE building_id = $1 AND committed_at IS NOT NULL
		ORDER BY committed_at DESC, shift_id DESC LIMIT 1
	`, buildingId).Scan(&shiftId)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ports.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return r.FindByBuildingAndShift(ctx, buildingId, shiftId)
}

// WorkingOnPath implements ports.PathRoster.
func (r *AssignmentRepo) WorkingOnPath(ctx context.Context, site shared.SiteCode, path shared.PathId) ([]shared.AssociateId, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `
		SELECT a.associate_id
		FROM labor_assignment la
		JOIN associate_shift a ON a.associate_id = la.associate_id
		WHERE a.site_code = $1 AND UPPER(BTRIM(la.active_path_id)) = $2
		  AND a.ended = FALSE AND a.on_break = FALSE
		ORDER BY a.associate_id
	`, string(site), string(path))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[shared.AssociateId])
}

var (
	_ ports.CurrentShiftPlans = (*ShiftPlanRepo)(nil)
	_ ports.PathRoster        = (*AssignmentRepo)(nil)
)
