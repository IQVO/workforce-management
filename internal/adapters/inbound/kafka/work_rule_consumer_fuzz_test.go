package kafka

import (
	"context"
	"testing"

	segmentio "github.com/segmentio/kafka-go"

	"github.com/claudioed/workforce-management/internal/adapters/kafka/cloudevents"
)

// The work-rule consumer is driven over the same in-memory copy, claims and a
// dead-letter writer that accepts everything as its unit tests: nothing fails,
// so every outcome of handleFetched is a deterministic one and the contract is
// that it is dead-lettered or skipped, committed, and returned as nil.

var fuzzedWorkRuleTypes = []string{
	cloudevents.TypeWorkRulePolicyChanged,
	cloudevents.TypeQualificationGranted,
	"com.warehouse.wms.workforce-scheduling.shift.ShiftScheduled",
	"com.warehouse.wms.somebody.else.Unrelated",
}

// checkWorkRuleOutcome asserts what every handled message must leave behind: one
// commit, at most one save or dead letter, and a copy that holds only policies
// inside the producer's own limits.
func checkWorkRuleOutcome(t *testing.T, h *workRuleHarness, raw []byte, err error) {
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
			t.Fatalf("the copy holds a policy that breaks the contract: %+v: %v (raw %q)", row, verr, raw)
		}
	}
	if len(h.dlq.written) == 1 && string(h.dlq.written[0].Value) != string(raw) {
		t.Fatalf("the dead letter altered the raw value (raw %q, dead letter %q)", raw, h.dlq.written[0].Value)
	}
}

// FuzzWorkRuleConsumerEventData: a well-formed CloudEvent envelope around ANY data
// payload and id never panics the consumer and never makes it return an error.
func FuzzWorkRuleConsumerEventData(f *testing.F) {
	f.Add(uint8(0), "ev-1", []byte(`{"site":"WH1","max_shift_minutes":600,"version":1}`))
	f.Add(uint8(0), "ev-2", []byte(`{"site":"WH1","max_shift_minutes":961,"version":1}`))
	f.Add(uint8(0), "ev-3", []byte(`{"site":"","max_shift_minutes":59,"version":0}`))
	f.Add(uint8(0), "ev-4", []byte(`{"site":"WH1","max_shift_minutes":"ten","version":"two"}`))
	f.Add(uint8(0), "ev-5", []byte(`{"site":"WH1","max_shift_minutes":1e30,"version":-1}`))
	f.Add(uint8(0), "", []byte(`null`))
	f.Add(uint8(1), "ev-6", []byte(`{}`))
	f.Add(uint8(3), "ev-7", []byte(`[]`))
	f.Fuzz(func(t *testing.T, typeIdx uint8, id string, data []byte) {
		raw := fuzzQualificationEnvelope(id, fuzzedWorkRuleTypes[int(typeIdx)%len(fuzzedWorkRuleTypes)], data)
		if raw == nil {
			t.Skip()
		}
		h := newWorkRuleHarness(t)
		err := h.consumer.handleFetched(context.Background(), segmentio.Message{Topic: WorkRuleTopic, Value: raw})
		checkWorkRuleOutcome(t, h, raw, err)
	})
}

// FuzzWorkRuleConsumerRawMessage: any bytes at all on the topic never panic the
// consumer and never make it return an error.
func FuzzWorkRuleConsumerRawMessage(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte(`not json`))
	f.Add([]byte{0x00, 0xff, '{'})
	f.Add([]byte(`{"specversion":"1.0","id":"a","source":"/s","type":"com.warehouse.wms.workforce-scheduling.workrulepolicy.WorkRulePolicyChanged","data":"x"}`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		h := newWorkRuleHarness(t)
		err := h.consumer.handleFetched(context.Background(), segmentio.Message{Topic: WorkRuleTopic, Value: raw})
		checkWorkRuleOutcome(t, h, raw, err)
	})
}
