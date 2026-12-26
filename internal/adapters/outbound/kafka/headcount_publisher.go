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

// pathHeadcountData is the CloudEvents `data` payload of PathHeadcountSampled
// (ADR 0049). It carries counts only: no associate id may ever be added.
type pathHeadcountData struct {
	SiteCode     string `json:"site_code"`
	PathId       string `json:"path_id"`
	WorkingHeads int    `json:"working_heads"`
	OnBreakHeads int    `json:"on_break_heads"`
	ObservedAt   string `json:"observed_at"`
	Version      int64  `json:"version"`
}

// encodeHeadcount encodes one PathHeadcountSampled for the integration topic,
// keyed and subjected <siteCode>/<pathId> so one path's samples stay ordered.
func (p *Publisher) encodeHeadcount(ctx context.Context, e shared.PathHeadcountSampled, propagator propagation.TextMapPropagator) (Encoded, error) {
	key := []byte(string(e.SiteCode) + "/" + string(e.PathId))
	b, err := cloudevents.New(cloudevents.Spec{
		ID:        p.newID(),
		Entity:    cloudevents.EntityAssignment,
		EventName: e.EventName(),
		Subject:   string(key),
		Time:      e.OccurredAt(),
		Stream:    cloudevents.StreamEvents,
		Version:   integrationSchemaVersion,
		Data: pathHeadcountData{
			SiteCode:     string(e.SiteCode),
			PathId:       string(e.PathId),
			WorkingHeads: e.WorkingHeads,
			OnBreakHeads: e.OnBreakHeads,
			ObservedAt:   e.OccurredAt().UTC().Format(time.RFC3339Nano),
			Version:      e.Version,
		},
	})
	if err != nil {
		return Encoded{}, fmt.Errorf("kafka publisher: encode cloudevent: %w", err)
	}
	enc := Encoded{
		Topic:     Topic,
		EventType: cloudevents.TypePathHeadcountSampled,
		Key:       key,
		Value:     b,
		Headers:   []segmentio.Header{cloudevents.ContentTypeHeader()},
	}
	propagator.Inject(ctx, propagation.TextMapCarrier(headerCarrier{headers: &enc.Headers}))
	return enc, nil
}
