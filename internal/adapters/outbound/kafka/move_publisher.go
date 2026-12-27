package kafka

import (
	"context"
	"fmt"
	"time"

	segmentio "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/propagation"

	"github.com/claudioed/workforce-management/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// labourMoveData is the CloudEvents `data` payload of LabourMoveRecommended
// (ADR 0049). Counts only: no associate id may ever be added.
type labourMoveData struct {
	RecommendationId string `json:"recommendation_id"`
	SiteCode         string `json:"site_code"`
	ShiftId          string `json:"shift_id"`
	FromPathId       string `json:"from_path_id"`
	ToPathId         string `json:"to_path_id"`
	Heads            int    `json:"heads"`
	CutoffAt         string `json:"cutoff_at"`
	ExpiresAt        string `json:"expires_at"`
}

// encodeLabourMove encodes one LabourMoveRecommended for the integration topic,
// keyed and subjected <siteCode>/<shiftId>.
func (p *Publisher) encodeLabourMove(ctx context.Context, e shared.LabourMoveRecommended, propagator propagation.TextMapPropagator) (Encoded, error) {
	key := []byte(shiftPlanKey(string(e.SiteCode), e.ShiftId))
	b, err := cloudevents.New(cloudevents.Spec{
		ID:        p.newID(),
		Entity:    cloudevents.EntityMoveRecommendation,
		EventName: e.EventName(),
		Subject:   string(key),
		Time:      e.OccurredAt(),
		Stream:    cloudevents.StreamEvents,
		Version:   integrationSchemaVersion,
		Data: labourMoveData{
			RecommendationId: e.RecommendationId,
			SiteCode:         string(e.SiteCode),
			ShiftId:          e.ShiftId,
			FromPathId:       string(e.FromPathId),
			ToPathId:         string(e.ToPathId),
			Heads:            e.Heads,
			CutoffAt:         e.CutoffAt.UTC().Format(time.RFC3339Nano),
			ExpiresAt:        e.ExpiresAt.UTC().Format(time.RFC3339Nano),
		},
	})
	if err != nil {
		return Encoded{}, fmt.Errorf("kafka publisher: encode cloudevent: %w", err)
	}
	enc := Encoded{
		Topic:     Topic,
		EventType: cloudevents.TypeLabourMoveRecommended,
		Key:       key,
		Value:     b,
		Headers:   []segmentio.Header{cloudevents.ContentTypeHeader()},
	}
	propagator.Inject(ctx, propagation.TextMapCarrier(headerCarrier{headers: &enc.Headers}))
	return enc, nil
}
