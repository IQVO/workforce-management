package telemetry

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func newWorkRuleObserverUnderTest(t *testing.T) (*WorkRuleObserver, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(previous) })
	o, err := NewWorkRuleObserver()
	if err != nil || o == nil {
		t.Fatalf("NewWorkRuleObserver = %v, %v", o, err)
	}
	t.Cleanup(func() { _ = o.Close() })
	return o, reader
}

func TestWorkRuleObserverCountsByOutcomeAndSource(t *testing.T) {
	o, reader := newWorkRuleObserverUnderTest(t)
	ctx := context.Background()
	for _, outcome := range []string{"applied", "applied", "duplicate", "stale", "poison", "retried"} {
		o.MessageHandled(ctx, outcome)
	}
	for _, source := range []string{"policy", "fallback", "fallback", "fallback"} {
		o.CapSource(ctx, source)
	}
	msgs, ok := collectMetric(t, reader, WorkRuleMessagesName)
	if !ok {
		t.Fatalf("%s was never recorded", WorkRuleMessagesName)
	}
	for k, v := range map[string]int64{"applied": 2, "duplicate": 1, "stale": 1, "poison": 1, "retried": 1} {
		if got := countsBy(t, msgs, "outcome")[k]; got != v {
			t.Errorf("messages[%s] = %d, want %d", k, got, v)
		}
	}
	capm, ok := collectMetric(t, reader, WorkRuleCapName)
	if !ok {
		t.Fatalf("%s was never recorded", WorkRuleCapName)
	}
	for k, v := range map[string]int64{"policy": 1, "fallback": 3} {
		if got := countsBy(t, capm, "source")[k]; got != v {
			t.Errorf("cap[%s] = %d, want %d", k, got, v)
		}
	}
}

// Telemetry carries no site, no associate and no event text: the only attribute
// keys that ever appear are the two closed sets.
func TestWorkRuleObserverCarriesOnlyTheClosedAttributes(t *testing.T) {
	o, reader := newWorkRuleObserverUnderTest(t)
	o.MessageHandled(context.Background(), "applied")
	o.CapSource(context.Background(), "policy")
	for name, key := range map[string]string{WorkRuleMessagesName: "outcome", WorkRuleCapName: "source"} {
		m, _ := collectMetric(t, reader, name)
		for _, p := range m.Data.(metricdata.Sum[int64]).DataPoints {
			if p.Attributes.Len() != 1 {
				t.Fatalf("%s carries %v, want only %q", name, p.Attributes, key)
			}
			if _, ok := p.Attributes.Value(attribute.Key(key)); !ok {
				t.Fatalf("%s carries %v, want only %q", name, p.Attributes, key)
			}
		}
	}
}

func TestWorkRuleObserverLastAppliedGauge(t *testing.T) {
	o, reader := newWorkRuleObserverUnderTest(t)
	if m, ok := collectMetric(t, reader, WorkRuleLastAppliedName); ok && len(m.Data.(metricdata.Gauge[int64]).DataPoints) != 0 {
		t.Fatal("the gauge reports a value before any message was applied")
	}
	at := time.Date(2026, 12, 1, 13, 0, 0, 0, time.UTC)
	o.Applied(context.Background(), at)
	m, ok := collectMetric(t, reader, WorkRuleLastAppliedName)
	if !ok {
		t.Fatal("the gauge was never recorded")
	}
	if g := m.Data.(metricdata.Gauge[int64]); len(g.DataPoints) != 1 || g.DataPoints[0].Value != at.Unix() {
		t.Fatalf("gauge = %+v, want %d", g, at.Unix())
	}
	o.Applied(context.Background(), at.Add(time.Hour))
	m, _ = collectMetric(t, reader, WorkRuleLastAppliedName)
	if got := m.Data.(metricdata.Gauge[int64]).DataPoints[0].Value; got != at.Add(time.Hour).Unix() {
		t.Fatalf("gauge = %d, want the later instant", got)
	}
}
