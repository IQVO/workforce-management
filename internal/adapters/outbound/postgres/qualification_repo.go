package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/qualification"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// qualificationColumns reads a row back with the days spelled by to_char, so
// nothing depends on the session's DateStyle or time zone; an absent day reads
// as the empty string.
const qualificationColumns = `COALESCE(to_char(valid_from, 'YYYY-MM-DD'), ''), COALESCE(to_char(valid_until, 'YYYY-MM-DD'), ''), version, revoked`

// QualificationRepo is a pgxpool-backed ports.QualificationCopy over the
// associate_qualifications table (migration 000007, ADR 0047): the local copy
// of workforce-scheduling's qualification events. Every statement joins the
// UnitOfWork transaction bound to ctx when there is one, so the consumer's
// claim and this upsert commit together.
type QualificationRepo struct {
	pool *pgxpool.Pool
}

// NewQualificationRepo constructs a QualificationRepo backed by pool.
func NewQualificationRepo(pool *pgxpool.Pool) *QualificationRepo {
	return &QualificationRepo{pool: pool}
}

func scanQualification(row pgx.Row, key qualification.Key) (qualification.Record, error) {
	rec := qualification.Record{Key: key}
	var from, until string
	if err := row.Scan(&from, &until, &rec.Version, &rec.Revoked); err != nil {
		return qualification.Record{}, err
	}
	rec.ValidFrom, rec.ValidUntil = qualification.Day(from), qualification.Day(until)
	return rec, nil
}

// Find loads the row for key; found is false when no row exists.
func (r *QualificationRepo) Find(ctx context.Context, key qualification.Key) (qualification.Record, bool, error) {
	rec, err := scanQualification(querierFrom(ctx, r.pool).QueryRow(ctx,
		`SELECT `+qualificationColumns+` FROM associate_qualifications WHERE associate_id = $1 AND name = $2`,
		string(key.AssociateId), key.Name), key)
	if errors.Is(err, pgx.ErrNoRows) {
		return qualification.Record{}, false, nil
	}
	if err != nil {
		return qualification.Record{}, false, err
	}
	return rec, true, nil
}

// Save upserts rec. The WHERE clause is the version guard of ADR 0047 enforced
// in the store: an existing row is replaced only by a strictly greater
// version, so an equal or older write is a no-op even when two writers race
// past the use case's own check; changed is false then (no row was written).
// A refusal by the data itself (SQLSTATE class 22 or 23) wraps
// ports.ErrStoreRejected.
func (r *QualificationRepo) Save(ctx context.Context, rec qualification.Record) (bool, error) {
	tag, err := querierFrom(ctx, r.pool).Exec(ctx, `
		INSERT INTO associate_qualifications (associate_id, name, valid_from, valid_until, version, revoked)
		VALUES ($1, $2, NULLIF($3::text, '')::date, NULLIF($4::text, '')::date, $5, $6)
		ON CONFLICT (associate_id, name) DO UPDATE SET
			valid_from = EXCLUDED.valid_from,
			valid_until = EXCLUDED.valid_until,
			version = EXCLUDED.version,
			revoked = EXCLUDED.revoked,
			updated_at = now()
		WHERE associate_qualifications.version < EXCLUDED.version
	`, string(rec.Key.AssociateId), rec.Key.Name, string(rec.ValidFrom), string(rec.ValidUntil), rec.Version, rec.Revoked)
	if err != nil {
		return false, classifyStoreError(err)
	}
	return tag.RowsAffected() > 0, nil
}

// classifyStoreError marks an error the data caused (SQLSTATE class 22, data
// exception, or 23, integrity constraint violation) with ports.ErrStoreRejected
// so the consumer parks the message at once. Any other error is returned as is:
// a lost connection, a timeout or a failover is transient and the message must
// be retried, never parked.
func classifyStoreError(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && len(pgErr.Code) >= 2 && (pgErr.Code[:2] == "22" || pgErr.Code[:2] == "23") {
		return fmt.Errorf("%w: %w", ports.ErrStoreRejected, err)
	}
	return err
}

// ListByAssociate returns every row held for the associate in byte order of
// the name, tombstones included.
func (r *QualificationRepo) ListByAssociate(ctx context.Context, associateId shared.AssociateId) ([]qualification.Record, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx,
		`SELECT name, `+qualificationColumns+` FROM associate_qualifications WHERE associate_id = $1 ORDER BY name COLLATE "C"`,
		string(associateId))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []qualification.Record{}
	for rows.Next() {
		rec := qualification.Record{Key: qualification.Key{AssociateId: associateId}}
		var from, until string
		if err := rows.Scan(&rec.Key.Name, &from, &until, &rec.Version, &rec.Revoked); err != nil {
			return nil, err
		}
		rec.ValidFrom, rec.ValidUntil = qualification.Day(from), qualification.Day(until)
		out = append(out, rec)
	}
	return out, rows.Err()
}

// QualificationConsumedEvents is the qualification consumer's
// ports.ProcessedEvents claim over qualification_consumed_events (one row per
// CloudEvents id). It joins the UnitOfWork bound to ctx, so a rolled-back apply
// also releases the claim and the redelivered message is applied again.
type QualificationConsumedEvents struct {
	pool *pgxpool.Pool
}

// NewQualificationConsumedEvents constructs the claim store over pool.
func NewQualificationConsumedEvents(pool *pgxpool.Pool) *QualificationConsumedEvents {
	return &QualificationConsumedEvents{pool: pool}
}

// MarkProcessed records eventId if absent, returning true iff this call newly
// recorded it.
func (c *QualificationConsumedEvents) MarkProcessed(ctx context.Context, eventId string) (bool, error) {
	tag, err := querierFrom(ctx, c.pool).Exec(ctx,
		`INSERT INTO qualification_consumed_events (event_id) VALUES ($1) ON CONFLICT (event_id) DO NOTHING`,
		eventId)
	if err != nil {
		return false, classifyStoreError(err)
	}
	return tag.RowsAffected() > 0, nil
}

// Compile-time assertions that both satisfy their ports.
var (
	_ ports.QualificationCopy = (*QualificationRepo)(nil)
	_ ports.ProcessedEvents   = (*QualificationConsumedEvents)(nil)
)
