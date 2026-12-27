package usecases

import (
	"context"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/workrule"
)

// RecordWorkRulePolicy applies one WorkRulePolicyChanged from workforce-scheduling
// to the local copy (ADR 0051). The claim on the CloudEvents id and the
// version-guarded save run in ONE unit of work: a failure rolls both back, so
// the redelivered message is applied again, and a committed claim makes every
// redelivery a no-op. Its outcomes are the closed set of RecordQualification:
// applied, duplicate, stale.
type RecordWorkRulePolicy struct {
	Policies  ports.WorkRulePolicyCopy
	Processed ports.ProcessedEvents
	// UnitOfWork brackets the claim and the save (ADR 0016); nil runs them back
	// to back (the in-memory configuration), where a claim survives a failed
	// save, so only a wired unit of work makes a retry re-apply.
	UnitOfWork ports.UnitOfWork
}

// Execute validates p, claims eventId and stores p when it supersedes the stored
// row. A policy that breaks the contract returns an error wrapping
// workrule.ErrInvalidPolicy before anything is claimed.
func (uc *RecordWorkRulePolicy) Execute(ctx context.Context, eventId string, p workrule.Policy) (outcome string, err error) {
	if err := p.Validate(); err != nil {
		return "", err
	}
	err = atomically(ctx, uc.UnitOfWork, func(ctx context.Context) error {
		isNew, err := uc.Processed.MarkProcessed(ctx, eventId)
		if err != nil {
			return err
		}
		if !isNew {
			outcome = OutcomeDuplicate
			return nil
		}
		stored, found, err := uc.Policies.Find(ctx, p.Site)
		if err != nil {
			return err
		}
		if !p.Supersedes(stored, found) {
			outcome = OutcomeStale
			return nil
		}
		changed, err := uc.Policies.Save(ctx, p)
		if err != nil {
			return err
		}
		if !changed {
			// The store's own guard refused it: another writer committed a
			// greater version between the Find above and this Save.
			outcome = OutcomeStale
			return nil
		}
		outcome = OutcomeApplied
		return nil
	})
	if err != nil {
		return "", err
	}
	return outcome, nil
}
