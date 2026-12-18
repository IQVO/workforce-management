package kafka

import (
	"context"
	"encoding/json"
	"testing"

	segmentio "github.com/segmentio/kafka-go"

	"github.com/claudioed/workforce-management/internal/adapters/kafka/cloudevents"
)

// The consumer below is driven over the same in-memory copy, claims and a DLQ that accepts every
// poison message as its unit tests (newHarness): nothing fails, so every outcome of handleFetched
// is a deterministic one (ignored type, malformed envelope, broken contract, applied) and the
// consumer contract is that it is dead-lettered or skipped, committed and returned as nil. An
// error would stop Run; a panic would kill the process.

var fuzzedLabourPlanTypes = []string{
	cloudevents.TypeLabourPlanCommitted,
	"com.warehouse.wes.warehouse-planning.labourplan.LabourPlanDriftDetected",
	"com.warehouse.wms.somebody.else.Unrelated",
}

// fuzzLabourPlanEnvelope wraps data (any bytes) in a CloudEvents 1.0 structured-mode envelope.
// Valid JSON is embedded as the data object, anything else as a string.
func fuzzLabourPlanEnvelope(id, typ string, data []byte) []byte {
	env := map[string]any{
		"specversion": "1.0", "id": id, "source": "/fuzz", "type": typ,
		"time": "2026-11-18T05:30:00Z", "datacontenttype": "application/json",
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

// checkLabourPlanOutcome asserts what every handled message must leave behind.
func checkLabourPlanOutcome(t *testing.T, h *harness, raw []byte, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("handleFetched returned %v for a never-failing use case (raw %q)", err, raw)
	}
	if len(h.reader.committed) != 1 {
		t.Fatalf("committed %d offsets, want exactly 1 (raw %q)", len(h.reader.committed), raw)
	}
	if h.copy.saves > 1 || len(h.dlq.written) > 1 || h.copy.saves+len(h.dlq.written) > 1 {
		t.Fatalf("one message produced %d saves and %d dead letters (raw %q)", h.copy.saves, len(h.dlq.written), raw)
	}
	for _, row := range h.copy.rows {
		if verr := row.Validate(); verr != nil {
			t.Fatalf("the copy holds a requirement that breaks the contract: %+v: %v (raw %q)", row, verr, raw)
		}
	}
	if len(h.dlq.written) == 1 {
		dl := h.dlq.written[0]
		if string(dl.Value) != string(raw) {
			t.Fatalf("the dead letter altered the raw value (raw %q, dead letter %q)", raw, dl.Value)
		}
	}
}

// FuzzLabourPlanConsumerEventData: a well-formed CloudEvent envelope around ANY data payload and
// id never panics the consumer and never makes it return an error; the offset is committed once,
// at most one row is stored (and it satisfies the contract) and a dead letter carries the raw bytes.
func FuzzLabourPlanConsumerEventData(f *testing.F) {
	f.Add(uint8(0), "ev-1", []byte(`{"site_id":"WH1","shift_id":"s-1","path_id":"PICK","planned_heads":6,"rate_units_per_hour":120,"hours":8,"heads_source":"forecast","version":2}`))
	f.Add(uint8(0), "ev-2", []byte(`{"site_id":"WH1","shift_id":"s-1","path_id":"PICK","planned_heads":-1,"version":1}`))
	f.Add(uint8(0), "ev-3", []byte(`{"site_id":" ","shift_id":"s-1","path_id":"PICK","planned_heads":1,"version":0}`))
	f.Add(uint8(0), "ev-4", []byte(`{"planned_heads":"six"}`))
	f.Add(uint8(0), "", []byte(`null`))
	f.Add(uint8(1), "ev-5", []byte(`{}`))
	f.Add(uint8(2), "ev-6", []byte(`[]`))
	f.Fuzz(func(t *testing.T, typeIdx uint8, id string, data []byte) {
		raw := fuzzLabourPlanEnvelope(id, fuzzedLabourPlanTypes[int(typeIdx)%len(fuzzedLabourPlanTypes)], data)
		if raw == nil {
			t.Skip()
		}
		h := newHarness(t)
		err := h.consumer.handleFetched(context.Background(), segmentio.Message{Topic: LabourPlanTopic, Value: raw})
		checkLabourPlanOutcome(t, h, raw, err)
	})
}

// FuzzLabourPlanConsumerRawMessage: any bytes at all on the topic never panic the consumer and
// never make it return an error (a non-CloudEvent is dead-lettered, then committed).
func FuzzLabourPlanConsumerRawMessage(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte(`not json`))
	f.Add([]byte{0x00, 0xff, '{'})
	f.Add([]byte(`{"event_id":"x","event_type":"LabourPlanCommitted","payload":{}}`))
	f.Add([]byte(`{"specversion":"1.0","id":"a","source":"/s","type":"com.warehouse.wes.warehouse-planning.labourplan.LabourPlanCommitted","data":"x"}`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		h := newHarness(t)
		err := h.consumer.handleFetched(context.Background(), segmentio.Message{Topic: LabourPlanTopic, Value: raw})
		checkLabourPlanOutcome(t, h, raw, err)
	})
}
