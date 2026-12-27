package kafka

// Consumer contract tests of the work-rule consumer (ADR 0051) against the PINNED
// copy of workforce-scheduling's apis/asyncapi.yaml
// (testdata/workforce-scheduling.asyncapi.yaml, registered in contracts/pinned.json;
// the pinned-contracts CI job fails when the copy drifts from
// IQVO/workforce-scheduling@develop). The loader, the example helper and the
// qualification consumer's own contract tests are in
// consumer_contract_workforce_scheduling_test.go. Golden fixtures are the
// producer spec's OWN examples, never hand-written.

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/claudioed/workforce-management/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/workforce-management/internal/domain/workrule"
)

// workRuleUnusedFields are the values of WorkRulePolicyChanged the contract
// requires and this context deliberately does not read or keep: the cap needs the
// longest shift only (ADR 0051).
var workRuleUnusedFields = []string{"min_rest_minutes", "max_weekly_minutes", "max_consecutive_days", "publish_notice_days", "occurred_at"}

// Consumed topic and type equal the producer's published channel and schema.
func TestWorkRuleConsumerReadsThePublishedChannelAndType(t *testing.T) {
	s := loadPinnedScheduling(t)
	ch, ok := s.Channels["workforceSchedulingEvents"]
	if !ok || ch.Address != WorkRuleTopic {
		t.Fatalf("pinned channel address = %q (found %v), want %q", ch.Address, ok, WorkRuleTopic)
	}
	if _, ok := ch.Messages["WorkRulePolicyChanged"]; !ok {
		t.Error("the pinned channel does not carry WorkRulePolicyChanged")
	}
	props, _ := s.Components.Schemas["WorkRulePolicyChangedEvent"]["properties"].(map[string]any)
	typ, _ := props["type"].(map[string]any)
	if typ["const"] != cloudevents.TypeWorkRulePolicyChanged {
		t.Errorf("WorkRulePolicyChangedEvent type const = %v, the consumer acts on %q", typ["const"], cloudevents.TypeWorkRulePolicyChanged)
	}
	schema, _ := props["dataschema"].(map[string]any)
	if want := cloudevents.ForeignDataSchema(workRuleSchemaRepo, cloudevents.StreamEvents, workRuleEventName, workRuleSchemaVersion); schema["const"] != want {
		t.Errorf("dataschema const = %v, the consumer requires %q", schema["const"], want)
	}
}

// Every field the producer requires in `data` is a field the consumer decodes or
// one it names as deliberately unused, and the consumer decodes nothing the
// producer does not publish.
func TestWorkRuleConsumerDecodesTheRequiredDataFields(t *testing.T) {
	s := loadPinnedScheduling(t)
	var decoded []string
	rt := reflect.TypeOf(workRuleData{})
	for i := range rt.NumField() {
		decoded = append(decoded, strings.Split(rt.Field(i).Tag.Get("json"), ",")[0])
	}
	schema := s.Components.Schemas["WorkRulePolicyChangedData"]
	props, _ := schema["properties"].(map[string]any)
	required := map[string]bool{}
	for _, r := range schema["required"].([]any) {
		name := r.(string)
		required[name] = true
		if !slices.Contains(decoded, name) && !slices.Contains(workRuleUnusedFields, name) {
			t.Errorf("WorkRulePolicyChangedData requires %q: decode it, or name it in workRuleUnusedFields with the reason", name)
		}
	}
	for _, field := range decoded {
		if _, ok := props[field]; !ok {
			t.Errorf("the consumer decodes %q, which WorkRulePolicyChangedData does not publish", field)
		}
	}
	for _, field := range workRuleUnusedFields {
		if !required[field] {
			t.Errorf("%q is named unused but the producer no longer requires it: drop it from workRuleUnusedFields", field)
		}
		if slices.Contains(decoded, field) {
			t.Errorf("%q is both decoded and named unused", field)
		}
	}
}

// The limits the consumer applies are the producer's documented ones.
func TestWorkRuleConsumerLimitsAreTheProducers(t *testing.T) {
	s := loadPinnedScheduling(t)
	props, _ := s.Components.Schemas["WorkRulePolicyChangedData"]["properties"].(map[string]any)
	minutes, _ := props["max_shift_minutes"].(map[string]any)
	if minutes["minimum"] != workrule.MinShiftMinutes || minutes["maximum"] != workrule.MaxShiftMinutes {
		t.Errorf("max_shift_minutes is %v..%v in the producer's schema, the consumer applies %d..%d", minutes["minimum"], minutes["maximum"], workrule.MinShiftMinutes, workrule.MaxShiftMinutes)
	}
	site, _ := props["site"].(map[string]any)
	if site["maxLength"] != workrule.MaxSiteBytes || site["minLength"] != 1 {
		t.Errorf("site is %v..%v in the producer's schema, the consumer applies 1..%d", site["minLength"], site["maxLength"], workrule.MaxSiteBytes)
	}
	version, _ := props["version"].(map[string]any)
	if version["minimum"] != 1 {
		t.Errorf("version minimum is %v in the producer's schema, the consumer applies 1", version["minimum"])
	}
}

// Every example of the message runs through the real consumer: it lands in the
// copy with the value of the example, nothing is dead-lettered.
func TestWorkRuleConsumerAppliesEveryProducerExample(t *testing.T) {
	s := loadPinnedScheduling(t)
	examples := s.Components.Messages["WorkRulePolicyChanged"].Examples
	if len(examples) != 2 {
		t.Fatalf("the pinned spec carries %d WorkRulePolicyChanged examples, want 2 (defined, changed): a new one needs its own test", len(examples))
	}
	for _, ex := range examples {
		h := newWorkRuleHarness(t)
		raw := s.example(t, "WorkRulePolicyChanged", ex.Name)
		m, err := decodeWorkRule(raw)
		if err != nil || !m.relevant || m.id == "" {
			t.Fatalf("%s: decode = %+v, %v", ex.Name, m, err)
		}
		h.handle(t, raw)
		data, _ := ex.Payload["data"].(map[string]any)
		got := h.copy.rows[m.policy.Site]
		if string(got.Site) != data["site"] || float64(got.MaxShiftMinutes) != toFloat(data["max_shift_minutes"]) || float64(got.Version) != toFloat(data["version"]) {
			t.Errorf("%s: the copy holds %+v, the example says %v", ex.Name, got, data)
		}
		if len(h.dlq.written) != 0 || len(h.reader.committed) != 1 {
			t.Errorf("%s: dead-lettered %d, committed %d", ex.Name, len(h.dlq.written), len(h.reader.committed))
		}
	}
}

func toFloat(v any) float64 {
	switch n := v.(type) {
	case int:
		return float64(n)
	case float64:
		return n
	}
	return -1
}

// A message the producer adds to the channel has to be decided on: either this
// consumer acts on it, or it is named here as ignored, deliberately, and its
// examples decode to "not ours", never to a policy and never to an error (which
// would park a valid message as poison).
func TestEveryMessageOfThePinnedChannelIsConsumedOrDeliberatelyIgnoredByTheWorkRuleConsumer(t *testing.T) {
	s := loadPinnedScheduling(t)
	consumed := []string{"WorkRulePolicyChanged"}
	ignored := []string{"ShiftScheduled", "ShiftCancelled", "QualificationGranted", "QualificationRevoked",
		"SchedulePublished", "AssociateScheduled", "AssociateUnscheduled", "CoverageGapDetected", "ScheduleAdherenceMissed", "TimeOffApproved",
		"FlexOfferOpened", "FlexOfferAccepted", "FlexOfferClosed"}
	for name := range s.Channels["workforceSchedulingEvents"].Messages {
		if !slices.Contains(consumed, name) && !slices.Contains(ignored, name) {
			t.Errorf("the pinned channel carries %s: decide whether the work-rule consumer acts on it or add it to the ignored list with its own test", name)
		}
	}
	for _, name := range ignored {
		examples := s.Components.Messages[name].Examples
		if len(examples) == 0 {
			t.Errorf("the pinned spec carries no %s example", name)
		}
		for _, ex := range examples {
			if m, err := decodeWorkRule(s.example(t, name, ex.Name)); err != nil || m.relevant {
				t.Errorf("%s/%s: decode = %+v, %v; want ignored without error", name, ex.Name, m, err)
			}
		}
	}
	for _, name := range consumed {
		if _, ok := s.Channels["workforceSchedulingEvents"].Messages[name]; !ok {
			t.Errorf("%s is named consumed but the pinned channel no longer carries it", name)
		}
	}
}
