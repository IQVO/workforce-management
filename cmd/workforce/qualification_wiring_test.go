package main

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/workforce-management/internal/domain/qualification"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

type stubQualificationCopy struct{}

func (stubQualificationCopy) Find(context.Context, qualification.Key) (qualification.Record, bool, error) {
	return qualification.Record{}, false, nil
}
func (stubQualificationCopy) Save(context.Context, qualification.Record) error { return nil }
func (stubQualificationCopy) ListByAssociate(context.Context, shared.AssociateId) ([]qualification.Record, error) {
	return nil, nil
}

type stubObserver struct{}

func (stubObserver) CaseMismatch(context.Context, shared.AssociateId, string, []string) {}
func (stubObserver) GateSource(context.Context, string)                                 {}
func (stubObserver) MessageHandled(context.Context, string)                             {}
func (stubObserver) Applied(context.Context, time.Time)                                 {}

// The API's AssignLabor reads the same local copy the consumer writes and
// reports to the same observer (ADR 0047): without them the gate would ignore
// every qualification that arrives.
func TestNewOLTPHandlerWiresTheQualificationCopyIntoTheGate(t *testing.T) {
	copyRepo := stubQualificationCopy{}
	observer := stubObserver{}
	h := newOLTPHandler(oltpHandlerDeps{qualifications: copyRepo, qualObserver: observer, logger: quietLogger()})
	if h.AssignLabor.Qualifications != copyRepo {
		t.Error("AssignLabor.Qualifications is not the composed copy")
	}
	if h.AssignLabor.QualificationObserver != observer {
		t.Error("AssignLabor.QualificationObserver is not the composed observer")
	}
}
