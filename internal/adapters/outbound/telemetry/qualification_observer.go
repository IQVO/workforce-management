package telemetry

import (
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// qualificationMeterName is this adapter's instrumentation scope for the
// qualification copy and its use in the AssignLabor gate (ADR 0047).
const qualificationMeterName = "github.com/claudioed/workforce-management/internal/adapters/outbound/telemetry/qualification"

// The instrument names are the ones the strangler's dashboards and exit
// criteria read (ADR 0047). They are flat on purpose: the case-mismatch counter
// and the last-applied gauge are named by that ADR, and the Prometheus
// exporter keeps a name that already ends in _total as it is.
const (
	// QualificationCaseMismatchName counts gate evaluations that found only a
	// case-variant of the required name (and so granted nothing).
	QualificationCaseMismatchName = "qualification_case_mismatch_total"
	// QualificationMessagesName counts consumed messages by outcome.
	QualificationMessagesName = "qualification_copy_messages_total"
	// QualificationCopyReadFailuresName counts gate evaluations whose read of
	// the copy failed while the legacy list decided anyway.
	QualificationCopyReadFailuresName = "qualification_copy_read_failures_total"
	// QualificationGateName counts AssignLabor gate decisions by source.
	QualificationGateName = "qualification_gate_total"
	// QualificationLastAppliedName is the Unix time of the last message that
	// changed the copy. It is a point in time, not a lag: it needs no clock
	// on the producer's side and no message to stay current.
	QualificationLastAppliedName = "qualification_copy_last_applied_unixtime"

	qualificationOutcomeKey = attribute.Key("outcome")
	qualificationSourceKey  = attribute.Key("source")
)

// QualificationObserver implements ports.QualificationObserver against the
// global MeterProvider (so until telemetry.Setup runs, recording is a cheap
// no-op) and logs a case-only mismatch at WARN.
type QualificationObserver struct {
	logger      *slog.Logger
	mismatch    metric.Int64Counter
	messages    metric.Int64Counter
	readFailed  metric.Int64Counter
	gate        metric.Int64Counter
	lastApplied atomic.Int64
	registered  metric.Registration
}

var _ ports.QualificationObserver = (*QualificationObserver)(nil)

// NewQualificationObserver registers the four instruments. It only fails on an
// invalid instrument name (a programming error). Close unregisters the gauge.
func NewQualificationObserver(logger *slog.Logger) (*QualificationObserver, error) {
	if logger == nil {
		logger = slog.Default()
	}
	meter := otel.Meter(qualificationMeterName)
	o := &QualificationObserver{logger: logger}
	var err error
	if o.mismatch, err = meter.Int64Counter(QualificationCaseMismatchName,
		metric.WithDescription("AssignLabor gate evaluations that found a held qualification differing from the required name only by case. Nothing is granted."),
		metric.WithUnit("{evaluation}")); err != nil {
		return nil, err
	}
	if o.messages, err = meter.Int64Counter(QualificationMessagesName,
		metric.WithDescription("Qualification events consumed from workforce-scheduling, by outcome (applied, duplicate, stale, tombstoned, poison, retried)."),
		metric.WithUnit("{message}")); err != nil {
		return nil, err
	}
	if o.readFailed, err = meter.Int64Counter(QualificationCopyReadFailuresName,
		metric.WithDescription("AssignLabor gate evaluations whose read of the qualification copy failed while the legacy certification list decided anyway."),
		metric.WithUnit("{evaluation}")); err != nil {
		return nil, err
	}
	if o.gate, err = meter.Int64Counter(QualificationGateName,
		metric.WithDescription("AssignLabor gate decisions by the side of the union that decided (legacy, copy, none)."),
		metric.WithUnit("{decision}")); err != nil {
		return nil, err
	}
	gauge, err := meter.Int64ObservableGauge(QualificationLastAppliedName,
		metric.WithDescription("Unix time of the last qualification event that changed the local copy; absent until one has."),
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
func (o *QualificationObserver) Close() error { return o.registered.Unregister() }

// CaseMismatch implements ports.QualificationObserver. Every value that came
// from an event or from the REST path is stripped of its line breaks inline,
// right before the logger call, then of the rest of the control characters and
// bounded (sanitizeLog).
func (o *QualificationObserver) CaseMismatch(ctx context.Context, associateId shared.AssociateId, required string, held []string) {
	o.mismatch.Add(ctx, 1)
	associate := strings.ReplaceAll(strings.ReplaceAll(string(associateId), "\n", ""), "\r", "")
	requiredName := strings.ReplaceAll(strings.ReplaceAll(required, "\n", ""), "\r", "")
	heldNames := make([]string, len(held))
	for i, name := range held {
		heldNames[i] = sanitizeLog(strings.ReplaceAll(strings.ReplaceAll(name, "\n", ""), "\r", ""))
	}
	o.logger.WarnContext(ctx, "qualification name differs from the required certification only by case; nothing is granted (names are compared byte for byte)",
		"associate_id", sanitizeLog(associate), "required", sanitizeLog(requiredName), "held", heldNames)
}

// CopyReadFailed implements ports.QualificationObserver. The associate id and
// the error text are stripped of their line breaks inline, right before the
// logger call, then of the rest of the control characters and bounded.
func (o *QualificationObserver) CopyReadFailed(ctx context.Context, associateId shared.AssociateId, err error) {
	o.readFailed.Add(ctx, 1)
	associate := strings.ReplaceAll(strings.ReplaceAll(string(associateId), "\n", ""), "\r", "")
	cause := strings.ReplaceAll(strings.ReplaceAll(err.Error(), "\n", ""), "\r", "")
	o.logger.WarnContext(ctx, "the qualification copy could not be read; the legacy certification list decided, so nothing is refused or granted differently",
		"associate_id", sanitizeLog(associate), "error", sanitizeLog(cause))
}

// GateSource implements ports.QualificationObserver.
func (o *QualificationObserver) GateSource(ctx context.Context, source string) {
	o.gate.Add(ctx, 1, metric.WithAttributes(qualificationSourceKey.String(source)))
}

// MessageHandled implements ports.QualificationObserver.
func (o *QualificationObserver) MessageHandled(ctx context.Context, outcome string) {
	o.messages.Add(ctx, 1, metric.WithAttributes(qualificationOutcomeKey.String(outcome)))
}

// Applied implements ports.QualificationObserver.
func (o *QualificationObserver) Applied(_ context.Context, at time.Time) {
	o.lastApplied.Store(at.Unix())
}
