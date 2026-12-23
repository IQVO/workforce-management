package telemetry

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func newObserverUnderTest(t *testing.T) (*QualificationObserver, *sdkmetric.ManualReader, *bytes.Buffer) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(previous) })
	logs := &bytes.Buffer{}
	o, err := NewQualificationObserver(slog.New(slog.NewTextHandler(logs, nil)))
	if err != nil || o == nil {
		t.Fatalf("NewQualificationObserver = %v, %v", o, err)
	}
	t.Cleanup(func() { _ = o.Close() })
	return o, reader, logs
}

func collectMetric(t *testing.T, reader *sdkmetric.ManualReader, name string) (metricdata.Metrics, bool) {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == name {
				return m, true
			}
		}
	}
	return metricdata.Metrics{}, false
}

func countsBy(t *testing.T, m metricdata.Metrics, key string) map[string]int64 {
	t.Helper()
	sum, ok := m.Data.(metricdata.Sum[int64])
	if !ok {
		t.Fatalf("%s is %T, want a Sum[int64]", m.Name, m.Data)
	}
	out := map[string]int64{}
	for _, p := range sum.DataPoints {
		v, _ := p.Attributes.Value(attribute.Key(key))
		out[v.AsString()] += p.Value
	}
	return out
}

func TestQualificationObserverCountsByOutcomeAndSource(t *testing.T) {
	o, reader, _ := newObserverUnderTest(t)
	ctx := context.Background()
	for _, outcome := range []string{"applied", "applied", "duplicate", "stale", "tombstoned", "poison"} {
		o.MessageHandled(ctx, outcome)
	}
	for _, source := range []string{"legacy", "copy", "copy", "none"} {
		o.GateSource(ctx, source)
	}
	msgs, ok := collectMetric(t, reader, "qualification_copy_messages_total")
	if !ok {
		t.Fatal("qualification_copy_messages_total was never recorded")
	}
	wantMsgs := map[string]int64{"applied": 2, "duplicate": 1, "stale": 1, "tombstoned": 1, "poison": 1}
	for k, v := range wantMsgs {
		if got := countsBy(t, msgs, "outcome")[k]; got != v {
			t.Errorf("messages[%s] = %d, want %d", k, got, v)
		}
	}
	gate, ok := collectMetric(t, reader, "qualification_gate_total")
	if !ok {
		t.Fatal("qualification_gate_total was never recorded")
	}
	for k, v := range map[string]int64{"legacy": 1, "copy": 2, "none": 1} {
		if got := countsBy(t, gate, "source")[k]; got != v {
			t.Errorf("gate[%s] = %d, want %d", k, got, v)
		}
	}
}

func TestQualificationObserverCaseMismatchCountsAndWarns(t *testing.T) {
	o, reader, logs := newObserverUnderTest(t)
	if _, ok := collectMetric(t, reader, "qualification_case_mismatch_total"); ok {
		if m, _ := collectMetric(t, reader, "qualification_case_mismatch_total"); len(m.Data.(metricdata.Sum[int64]).DataPoints) != 0 {
			t.Fatal("the counter has points before any mismatch")
		}
	}
	o.CaseMismatch(context.Background(), "EMP-1042", "pick", []string{"Pick", "PICK"})
	o.CaseMismatch(context.Background(), "EMP-1042", "pick", []string{"Pick"})
	m, ok := collectMetric(t, reader, "qualification_case_mismatch_total")
	if !ok {
		t.Fatal("qualification_case_mismatch_total was never recorded")
	}
	sum := m.Data.(metricdata.Sum[int64])
	if len(sum.DataPoints) != 1 || sum.DataPoints[0].Value != 2 || !sum.IsMonotonic {
		t.Fatalf("mismatch counter = %+v, want one monotonic point at 2 with no attribute", sum)
	}
	if sum.DataPoints[0].Attributes.Len() != 0 {
		t.Fatalf("the mismatch counter must not carry an associate or a name: %v", sum.DataPoints[0].Attributes)
	}
	out := logs.String()
	for _, want := range []string{"level=WARN", "associate_id=EMP-1042", "required=pick", "Pick"} {
		if !strings.Contains(out, want) {
			t.Errorf("log %q does not contain %q", out, want)
		}
	}
}

func TestQualificationObserverLastAppliedGauge(t *testing.T) {
	o, reader, _ := newObserverUnderTest(t)
	if _, ok := collectMetric(t, reader, "qualification_copy_last_applied_unixtime"); ok {
		if m, _ := collectMetric(t, reader, "qualification_copy_last_applied_unixtime"); len(m.Data.(metricdata.Gauge[int64]).DataPoints) != 0 {
			t.Fatal("the gauge reports a value before any message was applied")
		}
	}
	at := time.Date(2026, 12, 1, 13, 0, 0, 0, time.UTC)
	o.Applied(context.Background(), at)
	m, ok := collectMetric(t, reader, "qualification_copy_last_applied_unixtime")
	if !ok {
		t.Fatal("the gauge was never recorded")
	}
	g := m.Data.(metricdata.Gauge[int64])
	if len(g.DataPoints) != 1 || g.DataPoints[0].Value != at.Unix() {
		t.Fatalf("gauge = %+v, want %d", g, at.Unix())
	}
	later := at.Add(time.Hour)
	o.Applied(context.Background(), later)
	m, _ = collectMetric(t, reader, "qualification_copy_last_applied_unixtime")
	if got := m.Data.(metricdata.Gauge[int64]).DataPoints[0].Value; got != later.Unix() {
		t.Fatalf("gauge = %d, want the later instant %d", got, later.Unix())
	}
}

func TestQualificationObserverLogsWithoutALogger(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(previous) })
	o, err := NewQualificationObserver(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = o.Close() }()
	o.CaseMismatch(context.Background(), "EMP-1", "pick", []string{"Pick"}) // must not panic
}
