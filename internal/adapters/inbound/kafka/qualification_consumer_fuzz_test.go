package kafka

import (
	"context"
	"encoding/json"
	"testing"

	segmentio "github.com/segmentio/kafka-go"

	"github.com/claudioed/workforce-management/internal/adapters/kafka/cloudevents"
)

// The qualification consumer is driven over the same in-memory copy, claims and
// a dead-letter writer that accepts everything as its unit tests
// (newQualificationHarness): nothing fails, so every outcome of handleFetched is
// a deterministic one (ignored type, malformed envelope, broken contract,
// applied) and the contract is that it is dead-lettered or skipped, committed
// and returned as nil. An error would stop Run; a panic would kill the process.

var fuzzedQualificationTypes = []string{
	cloudevents.TypeQualificationGranted,
	cloudevents.TypeQualificationRevoked,
	"com.warehouse.wms.workforce-scheduling.shift.ShiftScheduled",
	"com.warehouse.wms.somebody.else.Unrelated",
}

// fuzzQualificationEnvelope wraps data (any bytes) in a CloudEvents 1.0
// structured-mode envelope. Valid JSON is embedded as the data object, anything
// else as a string.
func fuzzQualificationEnvelope(id, typ string, data []byte) []byte {
	env := map[string]any{
		"specversion": "1.0", "id": id, "source": "/fuzz", "type": typ,
		"time": "2026-12-01T13:00:00Z", "datacontenttype": "application/json",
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

// checkQualificationOutcome asserts what every handled message must leave behind.
func checkQualificationOutcome(t *testing.T, h *qualificationHarness, raw []byte, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("handleFetched returned %v for a never-failing use case (raw %q)", err, raw)
	}
	if len(h.reader.committed) != 1 {
		t.Fatalf("committed %d offsets, want exactly 1 (raw %q)", len(h.reader.committed), raw)
	}
	if h.copy.saves+len(h.dlq.written) > 1 {
		t.Fatalf("one message produced %d saves and %d dead letters (raw %q)", h.copy.saves, len(h.dlq.written), raw)
	}
	for _, row := range h.copy.rows {
		if verr := row.Validate(); verr != nil {
			t.Fatalf("the copy holds a record that breaks the contract: %+v: %v (raw %q)", row, verr, raw)
		}
	}
	if len(h.dlq.written) == 1 && string(h.dlq.written[0].Value) != string(raw) {
		t.Fatalf("the dead letter altered the raw value (raw %q, dead letter %q)", raw, h.dlq.written[0].Value)
	}
}

// FuzzQualificationConsumerEventData: a well-formed CloudEvent envelope around
// ANY data payload and id never panics the consumer and never makes it return an
// error; the offset is committed once, at most one row is stored (and it
// satisfies the contract) and a dead letter carries the raw bytes.
func FuzzQualificationConsumerEventData(f *testing.F) {
	f.Add(uint8(0), "ev-1", []byte(`{"associate_id":"EMP-1042","qualification":"forklift","valid_from":"2026-12-01","valid_until":"2027-11-30","version":2}`))
	f.Add(uint8(0), "ev-2", []byte(`{"associate_id":"EMP-1042","qualification":"Pick-Ünï","valid_from":"2026-12-01","version":3}`))
	f.Add(uint8(0), "ev-3", []byte(`{"associate_id":"a","qualification":"x","valid_from":"2026-12-02","valid_until":"2026-12-01","version":2}`))
	f.Add(uint8(1), "ev-4", []byte(`{"associate_id":"EMP-1042","qualification":"Pick-Ünï","version":5}`))
	f.Add(uint8(1), "ev-5", []byte(`{"associate_id":"","qualification":"x","version":0}`))
	f.Add(uint8(0), "ev-6", []byte(`{"version":"two"}`))
	f.Add(uint8(0), "", []byte(`null`))
	f.Add(uint8(2), "ev-7", []byte(`{}`))
	f.Add(uint8(3), "ev-8", []byte(`[]`))
	f.Fuzz(func(t *testing.T, typeIdx uint8, id string, data []byte) {
		raw := fuzzQualificationEnvelope(id, fuzzedQualificationTypes[int(typeIdx)%len(fuzzedQualificationTypes)], data)
		if raw == nil {
			t.Skip()
		}
		h := newQualificationHarness(t)
		err := h.consumer.handleFetched(context.Background(), segmentio.Message{Topic: QualificationTopic, Value: raw})
		checkQualificationOutcome(t, h, raw, err)
	})
}

// FuzzQualificationConsumerRawMessage: any bytes at all on the topic never panic
// the consumer and never make it return an error (a non-CloudEvent is
// dead-lettered, then committed).
func FuzzQualificationConsumerRawMessage(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte(`not json`))
	f.Add([]byte{0x00, 0xff, '{'})
	f.Add([]byte(`{"event_id":"x","event_type":"QualificationGranted","payload":{}}`))
	f.Add([]byte(`{"specversion":"1.0","id":"a","source":"/s","type":"com.warehouse.wms.workforce-scheduling.associate.QualificationGranted","data":"x"}`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		h := newQualificationHarness(t)
		err := h.consumer.handleFetched(context.Background(), segmentio.Message{Topic: QualificationTopic, Value: raw})
		checkQualificationOutcome(t, h, raw, err)
	})
}
