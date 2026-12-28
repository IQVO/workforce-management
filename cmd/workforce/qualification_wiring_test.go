package main

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/workforce-management/internal/adapters/outbound/postgres"
	"github.com/claudioed/workforce-management/internal/domain/qualification"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

type stubQualificationCopy struct{}

func (stubQualificationCopy) Find(context.Context, qualification.Key) (qualification.Record, bool, error) {
	return qualification.Record{}, false, nil
}
func (stubQualificationCopy) Save(context.Context, qualification.Record) (bool, error) {
	return false, nil
}
func (stubQualificationCopy) ListByAssociate(context.Context, shared.AssociateId) ([]qualification.Record, error) {
	return nil, nil
}

type stubObserver struct{}

func (stubObserver) CaseMismatch(context.Context, shared.AssociateId, string, []string) {}
func (stubObserver) CopyReadFailed(context.Context, shared.AssociateId, error)          {}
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

type stubClaims struct{}

func (stubClaims) MarkProcessed(context.Context, string) (bool, error) { return true, nil }

type stubUnitOfWork struct{}

func (stubUnitOfWork) Execute(ctx context.Context, fn func(context.Context) error) error {
	return fn(ctx)
}

// The recorder brackets the claim and the save in the composed unit of work and
// uses the composed copy and claim store; without the unit of work a failed save
// would leave its claim behind and the redelivery would be dropped as a duplicate.
func TestNewQualificationRecorderCarriesTheCopyTheClaimsAndTheUnitOfWork(t *testing.T) {
	copyRepo, claims, uow := stubQualificationCopy{}, stubClaims{}, stubUnitOfWork{}
	uc := newQualificationRecorder(copyRepo, claims, uow)
	if uc.Qualifications != copyRepo || uc.Processed != claims || uc.UnitOfWork != uow {
		t.Fatalf("recorder = %+v, want the composed copy, claims and unit of work", uc)
	}
}

// The move recommender asks the same copy and reports to the same observer as
// AssignLabor (ADR 0047): without the observer the legacy source of its checks
// would never be counted.
func TestWireMoveRecommendationsSharesTheQualificationCopyAndObserver(t *testing.T) {
	copyRepo := postgres.NewQualificationRepo(nil)
	observer := stubObserver{}
	record, _ := wireMoveRecommendations(bootConfig{moveRecommendations: true}, nil, &workforceRepos{qualifications: copyRepo}, nil, observer)
	if record == nil {
		t.Fatal("the recommender is not wired while the feature is on")
	}
	if record.Recommend.Qualifications != copyRepo {
		t.Error("RecommendMoves.Qualifications is not the composed copy")
	}
	if record.Recommend.QualificationObserver != observer {
		t.Error("RecommendMoves.QualificationObserver is not the composed observer")
	}
}
