package usecases

import (
	"context"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/qualification"
)

// The outcomes of RecordQualification, and of a consumed message in general.
// They are a closed set so the counter that carries them stays low-cardinality.
const (
	// OutcomeApplied: the copy changed (a grant, a renewal, or a revocation of
	// a qualification the copy held).
	OutcomeApplied = "applied"
	// OutcomeDuplicate: the CloudEvents id was already processed.
	OutcomeDuplicate = "duplicate"
	// OutcomeStale: the version was equal to or lower than the one held, a
	// grant older than a tombstone included.
	OutcomeStale = "stale"
	// OutcomeTombstoned: a revocation arrived before any grant and was kept as
	// a tombstone, so an older grant that arrives late is refused.
	OutcomeTombstoned = "tombstoned"
	// OutcomePoison: the message broke the published contract and was parked.
	// It is set by the consumer, never by RecordQualification.
	OutcomePoison = "poison"
	// OutcomeRetried: applying the message failed for a reason that is not the
	// message's fault (the database is unreachable, a timeout, a failover) and
	// the consumer will try again. One count per failed attempt, so a blocked
	// partition is visible. It is set by the consumer, never by
	// RecordQualification.
	OutcomeRetried = "retried"
)

// RecordQualification applies one QualificationGranted or QualificationRevoked
// from workforce-scheduling to the local copy (ADR 0047). The claim on the
// CloudEvents id and the version-guarded save run in ONE unit of work: a
// failure rolls both back, so the redelivered message is applied again, and a
// committed claim makes every redelivery a no-op.
type RecordQualification struct {
	Qualifications ports.QualificationCopy
	Processed      ports.ProcessedEvents
	// UnitOfWork brackets the claim and the save (ADR 0016); nil runs them
	// back to back (the in-memory configuration), where a claim survives a
	// failed save, so only a wired unit of work makes a retry re-apply.
	UnitOfWork ports.UnitOfWork
}

// Execute validates r, claims eventId and stores r when it supersedes the
// stored row. A record that breaks the contract returns an error wrapping
// qualification.ErrInvalidRecord before anything is claimed.
func (uc *RecordQualification) Execute(ctx context.Context, eventId string, r qualification.Record) (outcome string, err error) {
	if err := r.Validate(); err != nil {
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
		stored, found, err := uc.Qualifications.Find(ctx, r.Key)
		if err != nil {
			return err
		}
		if !r.Supersedes(stored, found) {
			outcome = OutcomeStale
			return nil
		}
		changed, err := uc.Qualifications.Save(ctx, r)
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
		if r.Revoked && !found {
			outcome = OutcomeTombstoned
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return outcome, nil
}
