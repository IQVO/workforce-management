package telemetry

import (
	"context"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/claudioed/workforce-management/internal/application/ports"
)

// workRuleMeterName is this adapter's instrumentation scope for the work-rule
// policy copy and its use in the hours cap (ADR 0051).
const workRuleMeterName = "github.com/claudioed/workforce-management/internal/adapters/outbound/telemetry/workrule"

// The instrument names are the ones the demotion of MAX_HOURS_PER_SHIFT reads
// (ADR 0051): flat on purpose, like the qualification ones, so the Prometheus
// exporter keeps a name that already ends in _total as it is.
const (
	// WorkRuleMessagesName counts consumed messages by outcome.
	WorkRuleMessagesName = "work_rule_policy_messages_total"
	// WorkRuleCapName counts resolutions of the per-shift hours cap by the side
	// that decided (policy, fallback): "fallback only" is measurable before the
	// environment variable is touched.
	WorkRuleCapName = "work_rule_cap_total"
	// WorkRuleLastAppliedName is the Unix time of the last message that changed
	// the copy: a point in time, not a lag.
	WorkRuleLastAppliedName = "work_rule_policy_last_applied_unixtime"
)

// WorkRuleObserver implements ports.WorkRuleObserver against the global
// MeterProvider (so until telemetry.Setup runs, recording is a cheap no-op). It
// logs nothing and its attributes are the closed sets "outcome" and "source":
// no site, no associate, no event text reaches telemetry.
type WorkRuleObserver struct {
	messages    metric.Int64Counter
	capped      metric.Int64Counter
	lastApplied atomic.Int64
	registered  metric.Registration
}

var _ ports.WorkRuleObserver = (*WorkRuleObserver)(nil)

// NewWorkRuleObserver registers the three instruments. It only fails on an
// invalid instrument name (a programming error). Close unregisters the gauge.
func NewWorkRuleObserver() (*WorkRuleObserver, error) {
	meter := otel.Meter(workRuleMeterName)
	o := &WorkRuleObserver{}
	var err error
	if o.messages, err = meter.Int64Counter(WorkRuleMessagesName,
		metric.WithDescription("Work-rule policy events consumed from workforce-scheduling, by outcome (applied, duplicate, stale, poison, retried)."),
		metric.WithUnit("{message}")); err != nil {
		return nil, err
	}
	if o.capped, err = meter.Int64Counter(WorkRuleCapName,
		metric.WithDescription("Resolutions of the per-shift hours cap by the side that decided (policy, fallback)."),
		metric.WithUnit("{resolution}")); err != nil {
		return nil, err
	}
	gauge, err := meter.Int64ObservableGauge(WorkRuleLastAppliedName,
		metric.WithDescription("Unix time of the last work-rule policy event that changed the local copy; absent until one has."),
		metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	o.registered, err = meter.RegisterCallback(func(_ context.Context, obs metric.Observer) error {
		if at := o.lastApplied.Load(); at > 0 {
			obs.ObserveInt64(gauge, at)
		}
		return nil
	}, gauge)
	if err != nil {
		return nil, err
	}
	return o, nil
}

// Close unregisters the gauge callback.
func (o *WorkRuleObserver) Close() error { return o.registered.Unregister() }

// CapSource implements ports.WorkRuleObserver.
func (o *WorkRuleObserver) CapSource(ctx context.Context, source string) {
	o.capped.Add(ctx, 1, metric.WithAttributes(attribute.String("source", source)))
}

// MessageHandled implements ports.WorkRuleObserver.
func (o *WorkRuleObserver) MessageHandled(ctx context.Context, outcome string) {
	o.messages.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", outcome)))
}

// Applied implements ports.WorkRuleObserver.
func (o *WorkRuleObserver) Applied(_ context.Context, at time.Time) {
	o.lastApplied.Store(at.Unix())
}
