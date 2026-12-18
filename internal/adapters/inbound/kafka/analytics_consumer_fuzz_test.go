package kafka_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"pgregory.net/rapid"

	inboundkafka "github.com/claudioed/workforce-management/internal/adapters/inbound/kafka"
	"github.com/claudioed/workforce-management/internal/adapters/kafka/cloudevents"
)

// fuzzedAnalyticsTypes are the types the projector dispatches on, one it must acknowledge without
// projecting (ShiftPlanCommitted) and one that is not this service's at all.
var fuzzedAnalyticsTypes = []string{
	cloudevents.TypeAssociateShiftStarted,
	cloudevents.TypeAssociateShiftEnded,
	cloudevents.TypeAssociateBreakStarted,
	cloudevents.TypeAssociateBreakEnded,
	cloudevents.TypeAssociateCertified,
	cloudevents.TypeLaborAssigned,
	cloudevents.TypeLaborReassigned,
	cloudevents.TypePathUnderstaffed,
	"com.warehouse.wes.workforce-management.shiftplan.ShiftPlanCommitted",
	"com.warehouse.wms.somebody.else.Unrelated",
}

// fuzzAnalyticsEnvelope wraps data (any bytes) in a CloudEvents 1.0 structured-mode envelope.
func fuzzAnalyticsEnvelope(id, typ string, data []byte) []byte {
	env := map[string]any{
		"specversion": "1.0", "id": id, "source": "/fuzz", "type": typ,
		"time": "2026-05-01T08:00:00Z", "datacontenttype": "application/json",
	}
	if json.Valid(data) {
		env["data"] = json.RawMessage(data)
	} else {
		env["data"] = string(data)
	}
	b, err := json.Marshal(env)
	if err != nil {
		return nil
	}
	return b
}

// checkAnalyticsOutcome: with a projection and an idempotency gate that never fail, HandleMessage
// returns nil or a decode error (the poison classification Run dead-letters at once); anything
// else would be retried forever. Each message applies at most one projection call.
func checkAnalyticsOutcome(t *testing.T, proj *fakeProjection, raw []byte, err error) {
	t.Helper()
	if err != nil && !strings.HasPrefix(err.Error(), "analytics: decode ") {
		t.Fatalf("HandleMessage returned %v: not nil and not a decode (poison) error (raw %q)", err, raw)
	}
	if len(proj.calls) > 1 {
		t.Fatalf("one message applied %d projection calls (raw %q)", len(proj.calls), raw)
	}
	if err != nil && len(proj.calls) != 0 {
		t.Fatalf("a message rejected as poison was still projected (raw %q)", raw)
	}
}

// FuzzAnalyticsConsumerEventData: a well-formed CloudEvent envelope around ANY data payload and
// id never panics the projector and never yields anything but nil or a decode error.
func FuzzAnalyticsConsumerEventData(f *testing.F) {
	f.Add(uint8(0), "ev-1", []byte(`{"associate_id":"a1"}`))
	f.Add(uint8(5), "ev-2", []byte(`{"associate_id":"a1","path_id":"pack"}`))
	f.Add(uint8(6), "ev-3", []byte(`{"to_path_id":"pack"}`))
	f.Add(uint8(7), "ev-4", []byte(`{"path_id":7}`))
	f.Add(uint8(0), "", []byte(`null`))
	f.Add(uint8(9), "ev-5", []byte(`[]`))
	f.Fuzz(func(t *testing.T, typeIdx uint8, id string, data []byte) {
		raw := fuzzAnalyticsEnvelope(id, fuzzedAnalyticsTypes[int(typeIdx)%len(fuzzedAnalyticsTypes)], data)
		if raw == nil {
			t.Skip()
		}
		proj := &fakeProjection{}
		c := &inboundkafka.AnalyticsConsumer{Projection: proj, Processed: newFakeProcessed()}
		checkAnalyticsOutcome(t, proj, raw, c.HandleMessage(context.Background(), raw))
	})
}

// FuzzAnalyticsConsumerRawMessage: any bytes at all never panic the projector and never yield
// anything but nil or a decode error.
func FuzzAnalyticsConsumerRawMessage(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte(`not json`))
	f.Add([]byte{0x00, 0xff, '{'})
	f.Add([]byte(`{"event_id":"x","event_type":"AssociateShiftStarted","payload":{}}`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		proj := &fakeProjection{}
		c := &inboundkafka.AnalyticsConsumer{Projection: proj, Processed: newFakeProcessed()}
		checkAnalyticsOutcome(t, proj, raw, c.HandleMessage(context.Background(), raw))
	})
}

type analyticsStreamEvent struct {
	id         string
	typ        string
	projecting bool
}

// drawAnalyticsStream draws n distinct events (unique ids) of any dispatched or ignored type.
func drawAnalyticsStream(t *rapid.T, n int) []analyticsStreamEvent {
	evs := make([]analyticsStreamEvent, n)
	for i := range evs {
		typ := rapid.SampledFrom(fuzzedAnalyticsTypes).Draw(t, "type")
		evs[i] = analyticsStreamEvent{id: "ev-" + string(rune('a'+i)), typ: typ, projecting: typ != fuzzedAnalyticsTypes[8] && typ != fuzzedAnalyticsTypes[9]}
	}
	return evs
}

// TestAnalyticsConsumerExactlyOnceProp: delivering a stream of events, with arbitrary redeliveries
// mixed in, applies each distinct projecting CloudEvents id exactly once, in the first delivery's
// order, and neither applies nor marks processed a type it does not project.
func TestAnalyticsConsumerExactlyOnceProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		proj := &fakeProjection{}
		processed := newFakeProcessed()
		c := &inboundkafka.AnalyticsConsumer{Projection: proj, Processed: processed}
		n := rapid.IntRange(1, 6).Draw(t, "distinct")
		evs := drawAnalyticsStream(t, n)
		order := rapid.SliceOfN(rapid.IntRange(0, n-1), n, 4*n).Draw(t, "deliveries")
		for i := 0; i < n; i++ { // every event is delivered at least once
			order = append(order, i)
		}
		var first []string
		seen := map[int]bool{}
		for _, i := range order {
			e := evs[i]
			raw := fuzzAnalyticsEnvelope(e.id, e.typ, []byte(`{"associate_id":"a1","path_id":"pack","to_path_id":"pack"}`))
			if err := c.HandleMessage(context.Background(), raw); err != nil {
				t.Fatalf("HandleMessage(%s): %v", e.typ, err)
			}
			if e.projecting && !seen[i] {
				first = append(first, e.id)
			}
			seen[i] = true
		}
		if len(processed.seen) != len(first) || len(proj.calls) != len(first) {
			t.Fatalf("%d ids marked processed and %d projection calls for %d distinct projecting events", len(processed.seen), len(proj.calls), len(first))
		}
		for i, call := range proj.calls {
			if call.eventId != first[i] {
				t.Fatalf("call %d applied %s, want %s (first-delivery order)", i, call.eventId, first[i])
			}
		}
	})
}
