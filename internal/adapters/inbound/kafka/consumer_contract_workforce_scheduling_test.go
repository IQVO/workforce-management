package kafka

// Consumer contract tests for the workforce-scheduling edge (ADR 0047):
// QualificationConsumer reads QualificationTopic
// (warehouse.workforce-scheduling.events) and acts on the full CloudEvents types
// cloudevents.TypeQualificationGranted and TypeQualificationRevoked only. The
// contract is the PINNED copy of workforce-scheduling's own apis/asyncapi.yaml
// (testdata/workforce-scheduling.asyncapi.yaml, registered in
// contracts/pinned.json; the pinned-contracts CI job fails when the copy drifts
// from IQVO/workforce-scheduling@develop). Provenance: copied verbatim from
// IQVO/workforce-scheduling develop at b8cfa4e. Since the previous pin the producer
// added the adherence event ScheduleAdherenceMissed (examples no-show and late) to
// the same topic, and now documents the attendance events it consumes; the roster,
// work-rule policy, coverage and adherence events on the topic are not acted on
// here and are ignored like the shift events.
// The producer's file is AsyncAPI 3.0:
// channel messages and operations, examples under components.messages.
//
// Golden fixtures are the producer spec's OWN examples, never hand-written.

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/claudioed/workforce-management/internal/adapters/kafka/cloudevents"
)

const pinnedWorkforceSchedulingSpec = "workforce-scheduling.asyncapi.yaml"

type pinnedSchedulingSpec struct {
	Channels map[string]struct {
		Address  string            `yaml:"address"`
		Messages map[string]refObj `yaml:"messages"`
	} `yaml:"channels"`
	Components struct {
		Messages map[string]struct {
			Examples []struct {
				Name    string         `yaml:"name"`
				Payload map[string]any `yaml:"payload"`
			} `yaml:"examples"`
		} `yaml:"messages"`
		Schemas map[string]map[string]any `yaml:"schemas"`
	} `yaml:"components"`
}

type refObj struct {
	Ref string `yaml:"$ref"`
}

func loadPinnedScheduling(t *testing.T) *pinnedSchedulingSpec {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", pinnedWorkforceSchedulingSpec))
	if err != nil {
		t.Fatal(err)
	}
	var s pinnedSchedulingSpec
	if err := yaml.Unmarshal(raw, &s); err != nil {
		t.Fatalf("parse pinned spec: %v", err)
	}
	return &s
}

// example returns the JSON of the named example of a message, as the producer's
// outbox would write it.
func (s *pinnedSchedulingSpec) example(t *testing.T, message, name string) []byte {
	t.Helper()
	for _, ex := range s.Components.Messages[message].Examples {
		if ex.Name == name {
			raw, err := json.Marshal(ex.Payload)
			if err != nil {
				t.Fatal(err)
			}
			return raw
		}
	}
	t.Fatalf("pinned spec has no example %q on message %s", name, message)
	return nil
}

// qualificationGoldens are the producer's own examples, by name.
func qualificationGoldens(t *testing.T) (granted, noExpiry, renewed, revoked []byte) {
	t.Helper()
	s := loadPinnedScheduling(t)
	return s.example(t, "QualificationGranted", "granted"),
		s.example(t, "QualificationGranted", "no-expiry"),
		s.example(t, "QualificationGranted", "renewed"),
		s.example(t, "QualificationRevoked", "revoked")
}

// Consumed topic and types equal the producer's published channel and schemas.
func TestQualificationConsumerReadsThePublishedChannelAndTypes(t *testing.T) {
	s := loadPinnedScheduling(t)
	ch, ok := s.Channels["workforceSchedulingEvents"]
	if !ok || ch.Address != QualificationTopic {
		t.Fatalf("pinned channel address = %q (found %v), want %q", ch.Address, ok, QualificationTopic)
	}
	for _, name := range []string{"QualificationGranted", "QualificationRevoked"} {
		if _, ok := ch.Messages[name]; !ok {
			t.Errorf("the pinned channel does not carry %s", name)
		}
	}
	for schema, want := range map[string]string{
		"QualificationGrantedEvent": cloudevents.TypeQualificationGranted,
		"QualificationRevokedEvent": cloudevents.TypeQualificationRevoked,
	} {
		props, _ := s.Components.Schemas[schema]["properties"].(map[string]any)
		typ, _ := props["type"].(map[string]any)
		if typ["const"] != want {
			t.Errorf("%s type const = %v, the consumer acts on %q", schema, typ["const"], want)
		}
	}
}

// Every field the producer requires in `data` is a field the consumer decodes,
// and the consumer decodes nothing the producer does not publish.
func TestQualificationConsumerDecodesTheRequiredDataFields(t *testing.T) {
	s := loadPinnedScheduling(t)
	var decoded []string
	rt := reflect.TypeOf(qualificationData{})
	for i := range rt.NumField() {
		decoded = append(decoded, strings.Split(rt.Field(i).Tag.Get("json"), ",")[0])
	}
	for _, schema := range []string{"QualificationGrantedData", "QualificationRevokedData"} {
		props, _ := s.Components.Schemas[schema]["properties"].(map[string]any)
		for _, r := range s.Components.Schemas[schema]["required"].([]any) {
			name := r.(string)
			// occurred_at is part of the contract and deliberately not kept.
			if name != "occurred_at" && !slices.Contains(decoded, name) {
				t.Errorf("%s requires %q and the consumer does not decode it", schema, name)
			}
		}
		for _, field := range decoded {
			if _, ok := props[field]; !ok && schema == "QualificationGrantedData" {
				t.Errorf("the consumer decodes %q, which %s does not publish", field, schema)
			}
		}
	}
}

// Every example of both messages decodes into a valid record of the right shape.
func TestQualificationConsumerDecodesEveryProducerExample(t *testing.T) {
	s := loadPinnedScheduling(t)
	n := 0
	for _, msg := range []string{"QualificationGranted", "QualificationRevoked"} {
		for _, ex := range s.Components.Messages[msg].Examples {
			n++
			m, err := decodeQualification(s.example(t, msg, ex.Name))
			if err != nil || !m.relevant {
				t.Fatalf("%s/%s: decode = %+v, %v", msg, ex.Name, m, err)
			}
			if m.rec.Revoked != (msg == "QualificationRevoked") || m.id == "" || m.rec.Version < 2 {
				t.Errorf("%s/%s decoded to %+v", msg, ex.Name, m)
			}
		}
	}
	if n != 4 {
		t.Fatalf("the pinned spec carries %d qualification examples, want 4 (granted, no-expiry, renewed, revoked): a new one needs its own test", n)
	}
}

// The producer's shift events share the topic and are ignored, not poison.
func TestQualificationConsumerIgnoresTheProducersShiftEvents(t *testing.T) {
	s := loadPinnedScheduling(t)
	for _, c := range []struct{ msg, name string }{{"ShiftScheduled", "scheduled"}, {"ShiftScheduled", "rescheduled"}, {"ShiftCancelled", "cancelled"}} {
		m, err := decodeQualification(s.example(t, c.msg, c.name))
		if err != nil || m.relevant {
			t.Errorf("%s/%s: decode = %+v, %v; want ignored without error", c.msg, c.name, m, err)
		}
	}
}

// The work-rule policy event shares the topic and is not consumed here: every
// example the producer publishes decodes to "not ours", never to a record and
// never to an error (which would park a valid message as poison).
func TestQualificationConsumerIgnoresTheProducersWorkRulePolicyEvent(t *testing.T) {
	s := loadPinnedScheduling(t)
	examples := s.Components.Messages["WorkRulePolicyChanged"].Examples
	if len(examples) == 0 {
		t.Fatal("the pinned spec carries no WorkRulePolicyChanged example")
	}
	for _, ex := range examples {
		raw := s.example(t, "WorkRulePolicyChanged", ex.Name)
		m, err := decodeQualification(raw)
		if err != nil || m.relevant {
			t.Errorf("WorkRulePolicyChanged/%s: decode = %+v, %v; want ignored without error", ex.Name, m, err)
		}
	}
}

// The roster events (a published work schedule and its amendments), the
// coverage event (its ADR 0014) and the adherence event share the
// topic too. Qualifications do not depend on them, so every example decodes to
// "not ours".
func TestQualificationConsumerIgnoresTheProducersRosterEvents(t *testing.T) {
	s := loadPinnedScheduling(t)
	for _, msg := range []string{"SchedulePublished", "AssociateScheduled", "AssociateUnscheduled", "CoverageGapDetected", "ScheduleAdherenceMissed"} {
		examples := s.Components.Messages[msg].Examples
		if len(examples) == 0 {
			t.Fatalf("the pinned spec carries no %s example", msg)
		}
		for _, ex := range examples {
			m, err := decodeQualification(s.example(t, msg, ex.Name))
			if err != nil || m.relevant {
				t.Errorf("%s/%s: decode = %+v, %v; want ignored without error", msg, ex.Name, m, err)
			}
		}
	}
}

// SchedulePublished made by an agent carries an optional initiated_by object on
// top of the shape of a REST publication; it is still not ours and still no error.
func TestQualificationConsumerIgnoresASchedulePublishedMadeByAnAgent(t *testing.T) {
	s := loadPinnedScheduling(t)
	raw := s.example(t, "SchedulePublished", "published-by-agent")
	var ev struct {
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal(raw, &ev); err != nil {
		t.Fatal(err)
	}
	if _, ok := ev.Data["initiated_by"].(map[string]any); !ok {
		t.Fatalf("the producer's published-by-agent example carries no initiated_by: %v", ev.Data)
	}
	m, err := decodeQualification(raw)
	if err != nil || m.relevant {
		t.Errorf("SchedulePublished/published-by-agent: decode = %+v, %v; want ignored without error", m, err)
	}
}

// Acting on an approved time off is a later feature (producer ADR 0018); until
// then it is skipped without error.
func TestQualificationConsumerIgnoresAnApprovedTimeOff(t *testing.T) {
	spec := loadPinnedScheduling(t)
	examples := spec.Components.Messages["TimeOffApproved"].Examples
	if len(examples) == 0 {
		t.Fatal("the pinned spec carries no TimeOffApproved example")
	}
	for _, ex := range examples {
		m, err := decodeQualification(spec.example(t, "TimeOffApproved", ex.Name))
		if err != nil || m.relevant {
			t.Errorf("%s: decode = %+v, %v; want ignored without error", ex.Name, m, err)
		}
	}
}

// Flex offers are not acted on by this consumer; it skips them without error.
func TestQualificationConsumerIgnoresFlexOffers(t *testing.T) {
	spec := loadPinnedScheduling(t)
	for _, name := range []string{"FlexOfferOpened", "FlexOfferAccepted", "FlexOfferClosed"} {
		examples := spec.Components.Messages[name].Examples
		if len(examples) == 0 {
			t.Fatalf("the pinned spec carries no %s example", name)
		}
		for _, ex := range examples {
			m, err := decodeQualification(spec.example(t, name, ex.Name))
			if err != nil || m.relevant {
				t.Errorf("%s/%s: decode = %+v, %v; want ignored without error", name, ex.Name, m, err)
			}
		}
	}
}

// A message the producer adds to the channel has to be decided on: either this
// consumer acts on it, or it is named here as ignored, deliberately.
func TestEveryMessageOfThePinnedChannelIsConsumedOrDeliberatelyIgnored(t *testing.T) {
	s := loadPinnedScheduling(t)
	consumed := []string{"QualificationGranted", "QualificationRevoked"}
	ignored := []string{"ShiftScheduled", "ShiftCancelled", "WorkRulePolicyChanged",
		"SchedulePublished", "AssociateScheduled", "AssociateUnscheduled", "CoverageGapDetected", "ScheduleAdherenceMissed", "TimeOffApproved", "FlexOfferOpened", "FlexOfferAccepted", "FlexOfferClosed"}
	for name := range s.Channels["workforceSchedulingEvents"].Messages {
		if !slices.Contains(consumed, name) && !slices.Contains(ignored, name) {
			t.Errorf("the pinned channel carries %s: decide whether this consumer acts on it or add it to the ignored list with its own test", name)
		}
	}
}
