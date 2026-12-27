package kafka

import (
	"fmt"
	"time"

	cesdk "github.com/cloudevents/sdk-go/v2/event"

	"github.com/claudioed/workforce-management/internal/adapters/decodeerr"
	"github.com/claudioed/workforce-management/internal/domain/moverecommendation"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// pathProjectionData is the part of warehouse-planning's PathProjectionUpdated
// (its ADR 0031) this context keeps. BacklogUnits is a pointer: a missing value
// is a broken contract, never an empty backlog.
type pathProjectionData struct {
	SiteId               string     `json:"site_id"`
	PathId               string     `json:"path_id"`
	State                string     `json:"state"`
	WorkingHeads         *int       `json:"working_heads"`
	RequiredHeads        *int       `json:"required_heads"`
	BacklogUnits         *int       `json:"backlog_units"`
	EarliestAtRiskCutoff *time.Time `json:"earliest_at_risk_cutoff"`
	EvaluatedAt          time.Time  `json:"evaluated_at"`
	Version              int64      `json:"version"`
}

// decodeProjection maps a PathProjectionUpdated to a validated projection (wire
// site_id stored as site_code, ADR 0035).
func decodeProjection(e cesdk.Event) (labourPlanMessage, error) {
	var d pathProjectionData
	if err := e.DataAs(&d); err != nil {
		return labourPlanMessage{}, fmt.Errorf("%w: decode %s data: %w", moverecommendation.ErrInvalidProjection, e.Type(), decodeerr.Data(e, &pathProjectionData{}))
	}
	if d.BacklogUnits == nil {
		return labourPlanMessage{}, fmt.Errorf("%w: backlog_units is missing", moverecommendation.ErrInvalidProjection)
	}
	p := moverecommendation.Projection{
		SiteCode: shared.NewSiteCode(d.SiteId), PathId: shared.PathId(d.PathId).Canonical(), State: d.State,
		WorkingHeads: d.WorkingHeads, RequiredHeads: d.RequiredHeads, BacklogUnits: *d.BacklogUnits,
		EarliestAtRiskCutoff: d.EarliestAtRiskCutoff, EvaluatedAt: d.EvaluatedAt, Version: d.Version,
	}
	if err := p.Validate(); err != nil {
		return labourPlanMessage{}, err
	}
	return labourPlanMessage{id: e.ID(), relevant: true, projection: &p}, nil
}
