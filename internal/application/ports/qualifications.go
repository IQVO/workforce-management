package ports

import (
	"context"
	"time"

	"github.com/claudioed/workforce-management/internal/domain/qualification"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// QualificationCopy is this context's local copy of workforce-scheduling's
// QualificationGranted and QualificationRevoked (ADR 0047): one row per
// (associate, qualification name), names compared byte for byte. It is written
// only by the qualification consumer and read by the AssignLabor gate.
type QualificationCopy interface {
	// Find returns the stored row for key; found is false (with a nil error)
	// when none has been received for it.
	Find(ctx context.Context, key qualification.Key) (rec qualification.Record, found bool, err error)
	// Save stores r, joining the UnitOfWork bound to ctx when there is one,
	// and reports whether the row changed. The store enforces the version
	// guard again (a stored row is replaced only by a greater version), so a
	// concurrent older write never wins: it returns changed=false and the
	// caller counts the message as stale, not as applied.
	Save(ctx context.Context, r qualification.Record) (changed bool, err error)
	// ListByAssociate returns every row held for the associate, revocations
	// (tombstones) included, in no promised order. An associate with none
	// yields an empty slice and a nil error.
	ListByAssociate(ctx context.Context, associateId shared.AssociateId) ([]qualification.Record, error)
}

// QualificationObserver makes the qualification copy and its use in the gate
// visible. The implementation lives in the outbound telemetry adapter; use
// cases and the consumer treat a nil value as "not observed".
type QualificationObserver interface {
	// CaseMismatch reports a gate evaluation that found no exact qualification
	// but did find held names equal to the required one ignoring case. It
	// never changes the decision; it makes a grant spelled "Pick" visible
	// where the gate needs "pick".
	CaseMismatch(ctx context.Context, associateId shared.AssociateId, required string, held []string)
	// CopyReadFailed reports that the gate could not read the associate's rows
	// of the copy but did not need them (the legacy list qualified the
	// associate), so the decision stands and only this report says the copy is
	// unreadable. It is the only trace of a broken copy during the window.
	CopyReadFailed(ctx context.Context, associateId shared.AssociateId, err error)
	// GateSource records which side of the union decided an AssignLabor gate:
	// "legacy", "copy" or "none".
	GateSource(ctx context.Context, source string)
	// MessageHandled records the outcome of one consumed message: "applied",
	// "duplicate", "stale", "tombstoned", "poison", or "retried" (one per
	// failed attempt the consumer will repeat).
	MessageHandled(ctx context.Context, outcome string)
	// Applied records the instant a message last changed the copy.
	Applied(ctx context.Context, at time.Time)
}
