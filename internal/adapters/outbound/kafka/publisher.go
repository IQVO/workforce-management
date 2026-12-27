// Package kafka provides a Kafka-backed ports.EventPublisher implementation.
// It publishes to the shared cross-service broker described in
// INTEGRATION.md, on topic warehouse.workforce.events (ADR-0026): one
// ShiftPlanCommitted CloudEvent per PathPlan line, and one message each for
// AssociateShiftStarted and AssociateShiftEnded (ADR 0046), and one per
// PathHeadcountSampled (ADR 0049).
package kafka

import (
	"context"
	"crypto/rand"
	"fmt"
	"slices"

	segmentio "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/claudioed/workforce-management/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// Topic is the shared warehouse-systems topic this service publishes to.
const Topic = "warehouse.workforce.events"

// tracerName identifies this adapter's instrumentation scope.
const tracerName = "github.com/claudioed/workforce-management/internal/adapters/outbound/kafka"

// integrationSchemaVersion is the dataschema version of every integration
// payload (urn:warehouse:workforce-management:events:<EventName>:v1).
const integrationSchemaVersion = 1

// associateShiftData is the CloudEvents `data` payload of the integration
// AssociateShiftStarted and AssociateShiftEnded messages (ADR 0046): the
// attendance facts workforce-scheduling compares with its published schedule.
// The event time is the clock fact (when the roster entry opened or closed).
// SiteCode is omitted when the site is unknown (a legacy row), so a consumer
// must treat absence as "unknown", never as a site.
type associateShiftData struct {
	AssociateId string `json:"associate_id"`
	SiteCode    string `json:"site_code,omitempty"`
}

// shiftPlanCommittedData is the CloudEvents `data` payload of one
// ShiftPlanCommitted PathPlan-line message. SiteCode is the canonical name of
// the plan key; BuildingId is its deprecated alias and carries the SAME value
// (ADR 0035, additive: building_id stays and is not removed). The Kafka key and
// the CloudEvents subject (<buildingId>/<shiftId>, whose first segment is the
// site code) are unchanged.
type shiftPlanCommittedData struct {
	SiteCode     string  `json:"site_code"`
	BuildingId   string  `json:"building_id"`
	ShiftId      string  `json:"shift_id"`
	PathId       string  `json:"path_id"`
	PlannedHeads int     `json:"planned_heads"`
	PlannedRate  float64 `json:"planned_rate"`
	PlannedHours float64 `json:"planned_hours"`
}

// Publisher implements ports.EventPublisher by publishing to Kafka. The
// domain-level ShiftPlanCommitted event carries only buildingId/shiftId (a
// ShiftPlan's identity); ShiftPlans is used to load the committed plan's
// PathPlan lines so one message can be fanned out per line, as
// INTEGRATION.md requires.
//
// Because Encode reads ShiftPlans, the transactional outbox (ADR 0016)
// calls Encode INSIDE the use case's transaction — that is the only way the
// lookup sees the plan the same transaction just saved.
type Publisher struct {
	writer     Writer
	shiftPlans ports.ShiftPlanRepo
	// newID mints each line message's CloudEvents id (NewEventID in
	// production; pinned in golden tests).
	newID func() string
}

// NewPublisher constructs a Publisher writing to brokers on Topic.
func NewPublisher(brokers []string, shiftPlans ports.ShiftPlanRepo) *Publisher {
	return NewPublisherWithWriter(&segmentio.Writer{
		BatchTimeout:           syncWriterBatchTimeout,
		RequiredAcks:           syncWriterRequiredAcks,
		Addr:                   segmentio.TCP(brokers...),
		Topic:                  Topic,
		Balancer:               &segmentio.Hash{},
		AllowAutoTopicCreation: true,
	}, shiftPlans)
}

// NewPublisherWithWriter constructs a Publisher over an explicit Writer
// (a fake in tests). writer is expected to have Topic pinned to Topic, as
// NewPublisher does; Encode leaves Message.Topic empty accordingly.
func NewPublisherWithWriter(writer Writer, shiftPlans ports.ShiftPlanRepo) *Publisher {
	return &Publisher{writer: writer, shiftPlans: shiftPlans, newID: NewEventID}
}

// Close releases the underlying Kafka writer's resources.
func (p *Publisher) Close() error {
	if w, ok := p.writer.(*segmentio.Writer); ok {
		return w.Close()
	}
	return nil
}

// Encode turns AssociateShiftStarted and AssociateShiftEnded into one message
// each (encodeAttendance, ADR 0046) and fans ShiftPlanCommitted events out into one wire-ready CloudEvents
// 1.0 structured-mode message per PathPlan line (ADR-0026). Every line message
// gets its OWN freshly minted CloudEvents `id` (minted here, once, so the
// outbox persists and later republishes the exact same id), `type`
// com.warehouse.wes.workforce-management.shiftplan.ShiftPlanCommitted, and
// `subject` = the ShiftPlan aggregate id "<buildingId>/<shiftId>" — the same
// value as the Kafka key; the line's path_id stays in `data`. Every other event type is ignored: the integration topic carries
// ShiftPlanCommitted, the two attendance events, PathHeadcountSampled and LabourMoveRecommended (ADR 0049) only. Every message is keyed with
// shiftPlanKey(buildingId, shiftId) — the ShiftPlan aggregate's identity
// (ShiftPlan is keyed by building + shift, see internal/domain/shiftplan) —
// so every PathPlan-line message for the same commit, and every subsequent
// commit for the same building/shift, is routed to the same partition and
// consumed in order regardless of the topic's partition count (ADR-0023;
// mirrors AnalyticsPublisher's existing aggregate-id keying).
//
// The current span context (if any) is injected into every message's
// headers so downstream services' consume spans are children of the span
// active when the event was raised — whether the message is written
// straight away by Publish or persisted to the outbox and written later
// by the relay.
func (p *Publisher) Encode(ctx context.Context, events ...shared.DomainEvent) ([]Encoded, error) {
	var out []Encoded
	propagator := otel.GetTextMapPropagator()
	for _, e := range events {
		enc, single, err := p.encodeSingle(ctx, e, propagator)
		if err != nil {
			return nil, err
		}
		if single {
			out = append(out, enc)
			continue
		}
		committed, ok := e.(shared.ShiftPlanCommitted)
		if !ok {
			continue
		}
		sp, err := p.shiftPlans.FindByBuildingAndShift(ctx, committed.BuildingId, committed.ShiftId)
		if err != nil {
			return nil, fmt.Errorf("kafka publisher: load committed shift plan: %w", err)
		}
		key := []byte(shiftPlanKey(committed.BuildingId, committed.ShiftId))
		for _, line := range sp.Lines() {
			b, err := cloudevents.New(cloudevents.Spec{
				ID:        p.newID(),
				Entity:    cloudevents.EntityShiftPlan,
				EventName: committed.EventName(),
				Subject:   string(key),
				Time:      committed.OccurredAt(),
				Stream:    cloudevents.StreamEvents,
				Version:   integrationSchemaVersion,
				Data: shiftPlanCommittedData{
					SiteCode:     committed.SiteCode(),
					BuildingId:   committed.BuildingId,
					ShiftId:      committed.ShiftId,
					PathId:       string(line.PathId),
					PlannedHeads: line.PlannedHeads,
					PlannedRate:  line.PlannedRate,
					PlannedHours: line.PlannedHours,
				},
			})
			if err != nil {
				return nil, fmt.Errorf("kafka publisher: encode cloudevent: %w", err)
			}
			enc := Encoded{
				Topic:     Topic,
				EventType: cloudevents.TypeShiftPlanCommitted,
				Key:       key,
				Value:     b,
				Headers:   []segmentio.Header{cloudevents.ContentTypeHeader()},
			}
			propagator.Inject(ctx, propagation.TextMapCarrier(headerCarrier{headers: &enc.Headers}))
			out = append(out, enc)
		}
	}
	return out, nil
}

// encodeSingle encodes the events that are one integration message each. The
// bool is false for any other event.
func (p *Publisher) encodeSingle(ctx context.Context, e shared.DomainEvent, propagator propagation.TextMapPropagator) (Encoded, bool, error) {
	if sampled, ok := e.(shared.PathHeadcountSampled); ok {
		enc, err := p.encodeHeadcount(ctx, sampled, propagator)
		return enc, true, err
	}
	if move, ok := e.(shared.LabourMoveRecommended); ok {
		enc, err := p.encodeLabourMove(ctx, move, propagator)
		return enc, true, err
	}
	return p.encodeAttendance(ctx, e, propagator)
}

// encodeAttendance encodes AssociateShiftStarted and AssociateShiftEnded as one
// integration message each (ADR 0046). Key and CloudEvents subject are the
// associate id, the same value the analytics topic uses, so one associate's
// attendance is ordered on one partition. The bool is false for any other event.
func (p *Publisher) encodeAttendance(ctx context.Context, e shared.DomainEvent, propagator propagation.TextMapPropagator) (Encoded, bool, error) {
	var (
		id         shared.AssociateId
		site       shared.SiteCode
		typ        string
		occurredAt = e.OccurredAt()
	)
	switch ev := e.(type) {
	case shared.AssociateShiftStarted:
		id, site, typ = ev.AssociateId, ev.SiteCode, cloudevents.TypeAssociateShiftStarted
	case shared.AssociateShiftEnded:
		id, site, typ = ev.AssociateId, ev.SiteCode, cloudevents.TypeAssociateShiftEnded
	default:
		return Encoded{}, false, nil
	}
	key := []byte(id)
	b, err := cloudevents.New(cloudevents.Spec{
		ID:        p.newID(),
		Entity:    cloudevents.EntityAssociate,
		EventName: e.EventName(),
		Subject:   string(key),
		Time:      occurredAt,
		Stream:    cloudevents.StreamEvents,
		Version:   integrationSchemaVersion,
		Data:      associateShiftData{AssociateId: string(id), SiteCode: string(site)},
	})
	if err != nil {
		return Encoded{}, false, fmt.Errorf("kafka publisher: encode cloudevent: %w", err)
	}
	enc := Encoded{
		Topic:     Topic,
		EventType: typ,
		Key:       key,
		Value:     b,
		Headers:   []segmentio.Header{cloudevents.ContentTypeHeader()},
	}
	propagator.Inject(ctx, propagation.TextMapCarrier(headerCarrier{headers: &enc.Headers}))
	return enc, true, nil
}

// Publish encodes events (see Encode) and writes the result to Topic in one
// broker round-trip, inside a `kafka.publish <topic>` producer span.
func (p *Publisher) Publish(ctx context.Context, events ...shared.DomainEvent) error {
	encoded, err := p.Encode(ctx, events...)
	if err != nil {
		return err
	}
	if len(encoded) == 0 {
		return nil
	}
	return p.writeMessages(ctx, encoded)
}

// writeMessages writes encoded in one broker call, each message inside its own
// `kafka.publish <topic>` producer span whose context replaces the headers
// Encode captured.
func (p *Publisher) writeMessages(ctx context.Context, encoded []Encoded) error {
	msgs := make([]segmentio.Message, len(encoded))
	spans := make([]trace.Span, len(encoded))
	for i, enc := range encoded {
		msgs[i] = enc.message(false)
		// Encode stored the caller's context; publish under the current one.
		msgs[i].Headers = withoutTraceContext(msgs[i].Headers)
		spans[i] = startProducerSpan(ctx, Topic, &msgs[i])
	}

	err := p.writer.WriteMessages(ctx, msgs...)
	endProducerSpans(spans, err)
	return err
}

// withoutTraceContext copies headers minus the propagator's fields.
func withoutTraceContext(headers []segmentio.Header) []segmentio.Header {
	fields := otel.GetTextMapPropagator().Fields()
	return slices.DeleteFunc(slices.Clone(headers), func(h segmentio.Header) bool {
		return slices.Contains(fields, h.Key)
	})
}

// shiftPlanKey builds the Kafka partition key for a ShiftPlan aggregate.
// ShiftPlan has no single-field id — it is keyed by (buildingId, shiftId)
// everywhere else in this codebase (see internal/domain/shiftplan and the
// postgres repo's composite primary key) — so the message key mirrors that
// same composite identity rather than inventing a new one.
func shiftPlanKey(buildingId, shiftId string) string {
	return buildingId + "/" + shiftId
}

// NewEventID generates a random UUID v4 without pulling in a UUID
// dependency. It is exported so a composition root
// can supply it as the analytics publisher's CloudEvents id minter without
// duplicating the generator.
func NewEventID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// Compile-time assertions: Publisher is both a direct publisher and an
// outbox-feeding Encoder.
var (
	_ ports.EventPublisher = (*Publisher)(nil)
	_ Encoder              = (*Publisher)(nil)
)
