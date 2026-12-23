//go:build integration

package postgres

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/qualification"
)

// qualificationPool cleans the qualification copy and its claim table on the
// shared migrated pool from TestMain.
func qualificationPool(t *testing.T) *QualificationRepo {
	t.Helper()
	pool := testPool(t)
	for _, table := range []string{"associate_qualifications", "qualification_consumed_events"} {
		if _, err := pool.Exec(context.Background(), "DELETE FROM "+table); err != nil {
			t.Fatalf("clean %s: %v", table, err)
		}
	}
	return NewQualificationRepo(pool)
}

func grantRec(t *testing.T, associate, name, from, until string, version int) qualification.Record {
	t.Helper()
	r, err := qualification.NewGrant(associate, name, from, until, version)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func revokeRec(t *testing.T, associate, name string, version int) qualification.Record {
	t.Helper()
	r, err := qualification.NewRevocation(associate, name, version)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestQualificationRepo_FindMissingRowIsNotFound(t *testing.T) {
	repo := qualificationPool(t)
	_, found, err := repo.Find(context.Background(), qualification.Key{AssociateId: "EMP-1", Name: "pick"})
	if err != nil || found {
		t.Fatalf("Find on an empty copy = found %v, err %v; want not found, nil", found, err)
	}
	list, err := repo.ListByAssociate(context.Background(), "EMP-1")
	if err != nil || list == nil || len(list) != 0 {
		t.Fatalf("ListByAssociate on an empty copy = %#v, %v; want an empty non-nil slice", list, err)
	}
}

// The store enforces the version guard on its own: only a strictly greater
// version replaces the row, an equal or older one is a no-op, and the window
// round trips with its open end.
func TestQualificationRepo_SaveAppliesOnlyAGreaterVersion(t *testing.T) {
	repo := qualificationPool(t)
	ctx := context.Background()
	key := qualification.Key{AssociateId: "EMP-1042", Name: "forklift"}
	for _, step := range []struct {
		label string
		save  qualification.Record
		want  qualification.Record
	}{
		{"first grant", grantRec(t, "EMP-1042", "forklift", "2026-12-01", "2027-11-30", 2), grantRec(t, "EMP-1042", "forklift", "2026-12-01", "2027-11-30", 2)},
		{"renewal", grantRec(t, "EMP-1042", "forklift", "2026-12-01", "", 4), grantRec(t, "EMP-1042", "forklift", "2026-12-01", "", 4)},
		{"equal version", grantRec(t, "EMP-1042", "forklift", "2026-01-01", "2026-01-02", 4), grantRec(t, "EMP-1042", "forklift", "2026-12-01", "", 4)},
		{"older version", grantRec(t, "EMP-1042", "forklift", "2026-01-01", "2026-01-02", 3), grantRec(t, "EMP-1042", "forklift", "2026-12-01", "", 4)},
		{"revoke", revokeRec(t, "EMP-1042", "forklift", 5), revokeRec(t, "EMP-1042", "forklift", 5)},
		{"older grant behind the revoke", grantRec(t, "EMP-1042", "forklift", "2026-12-01", "", 4), revokeRec(t, "EMP-1042", "forklift", 5)},
		{"grant at the revoke's version", grantRec(t, "EMP-1042", "forklift", "2026-12-01", "", 5), revokeRec(t, "EMP-1042", "forklift", 5)},
		{"grant after the revoke", grantRec(t, "EMP-1042", "forklift", "2026-12-09", "2026-12-10", 6), grantRec(t, "EMP-1042", "forklift", "2026-12-09", "2026-12-10", 6)},
	} {
		changed, err := repo.Save(ctx, step.save)
		if err != nil {
			t.Fatalf("%s: Save: %v", step.label, err)
		}
		if changed != (step.want == step.save) {
			t.Fatalf("%s: Save reported changed=%v, want %v (the row changes exactly when the write wins)", step.label, changed, step.want == step.save)
		}
		got, found, err := repo.Find(ctx, key)
		if err != nil || !found || got != step.want {
			t.Fatalf("%s: Find = %+v (found %v, err %v), want %+v", step.label, got, found, err, step.want)
		}
	}
}

// A revocation with no earlier grant is stored as a tombstone and an older
// grant that arrives late does not bring the qualification back.
func TestQualificationRepo_ATombstoneRefusesAnOlderGrant(t *testing.T) {
	repo := qualificationPool(t)
	ctx := context.Background()
	if _, err := repo.Save(ctx, revokeRec(t, "EMP-1", "pick", 5)); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Save(ctx, grantRec(t, "EMP-1", "pick", "2026-12-01", "", 3)); err != nil {
		t.Fatal(err)
	}
	got, _, _ := repo.Find(ctx, qualification.Key{AssociateId: "EMP-1", Name: "pick"})
	if !got.Revoked || got.Version != 5 {
		t.Fatalf("the copy holds %+v, want the tombstone at version 5", got)
	}
}

// Names are keys compared byte for byte: case, surrounding blanks and the
// precomposed versus decomposed spelling of one letter all make distinct rows,
// and another associate's rows never leak into a listing. The listing is in byte
// order, which a default collation would not give.
func TestQualificationRepo_KeysAreExactAndListedInByteOrder(t *testing.T) {
	repo := qualificationPool(t)
	ctx := context.Background()
	names := []string{"pick", "Pick", "PICK", "pick ", " pick", "caf\u00e9", "cafe\u0301", "b1", "B2", "a1", "Z9", "\u00e91"}
	for i, name := range names {
		if _, err := repo.Save(ctx, grantRec(t, "EMP-1", name, "2026-12-01", "", 2+i)); err != nil {
			t.Fatalf("Save %q: %v", name, err)
		}
	}
	if _, err := repo.Save(ctx, grantRec(t, "EMP-2", "pick", "2026-12-01", "", 2)); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Save(ctx, grantRec(t, "emp-1", "pick", "2026-12-01", "", 2)); err != nil {
		t.Fatal(err)
	}
	got, err := repo.ListByAssociate(ctx, "EMP-1")
	if err != nil {
		t.Fatal(err)
	}
	var gotNames []string
	for _, r := range got {
		gotNames = append(gotNames, r.Key.Name)
	}
	want := slices.Clone(names)
	slices.Sort(want) // Go sorts strings bytewise
	if !slices.Equal(gotNames, want) {
		t.Fatalf("listing = %q, want byte order %q", gotNames, want)
	}
	if _, found, _ := repo.Find(ctx, qualification.Key{AssociateId: "EMP-1", Name: "pICK"}); found {
		t.Fatal("a name that differs only by case must not be found")
	}
}

// The collation of the key columns is pinned by a test on the catalogue: the
// test image is alpine, whose libc orders bytes, so the contract passes there
// and would fail on a Debian database.
func TestAssociateQualificationsKeyColumnsAreCollatedC(t *testing.T) {
	pool := testPool(t)
	rows, err := pool.Query(context.Background(), `
		SELECT column_name, COALESCE(collation_name, '')
		FROM information_schema.columns
		WHERE table_name = 'associate_qualifications' AND column_name IN ('associate_id', 'name')
		ORDER BY column_name`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	got := map[string]string{}
	for rows.Next() {
		var col, coll string
		if err := rows.Scan(&col, &coll); err != nil {
			t.Fatal(err)
		}
		got[col] = coll
	}
	if got["associate_id"] != "C" || got["name"] != "C" || len(got) != 2 {
		t.Fatalf("collations = %v, want associate_id and name both C", got)
	}
}

// The CHECK constraints are a backstop for a writer that is not this service.
func TestAssociateQualificationsConstraintsRefuseBrokenRows(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	cases := map[string]string{
		"a grant without a first day":     `INSERT INTO associate_qualifications (associate_id, name, version, revoked) VALUES ('a', 'x', 2, false)`,
		"a window ending before it began": `INSERT INTO associate_qualifications (associate_id, name, valid_from, valid_until, version, revoked) VALUES ('a', 'x', '2026-12-02', '2026-12-01', 2, false)`,
		"a tombstone holding a window":    `INSERT INTO associate_qualifications (associate_id, name, valid_from, version, revoked) VALUES ('a', 'x', '2026-12-02', 2, true)`,
		"version zero":                    `INSERT INTO associate_qualifications (associate_id, name, valid_from, version, revoked) VALUES ('a', 'x', '2026-12-02', 0, false)`,
		"an empty name":                   `INSERT INTO associate_qualifications (associate_id, name, valid_from, version, revoked) VALUES ('a', '', '2026-12-02', 2, false)`,
		"an empty associate":              `INSERT INTO associate_qualifications (associate_id, name, valid_from, version, revoked) VALUES ('', 'x', '2026-12-02', 2, false)`,
		"a 65-byte name":                  `INSERT INTO associate_qualifications (associate_id, name, valid_from, version, revoked) VALUES ('a', repeat('n', 65), '2026-12-02', 2, false)`,
		"a 65-byte associate id":          `INSERT INTO associate_qualifications (associate_id, name, valid_from, version, revoked) VALUES (repeat('a', 65), 'x', '2026-12-02', 2, false)`,
		"a 33-rune, 66-byte name":         `INSERT INTO associate_qualifications (associate_id, name, valid_from, version, revoked) VALUES ('a', repeat('é', 33), '2026-12-02', 2, false)`,
		"a 66-byte associate id":          `INSERT INTO associate_qualifications (associate_id, name, valid_from, version, revoked) VALUES (repeat('é', 33), 'x', '2026-12-02', 2, false)`,
	}
	for label, stmt := range cases {
		if _, err := pool.Exec(ctx, stmt); err == nil {
			t.Errorf("%s: the insert was accepted", label)
			clearCopy(t)
		}
	}
	// The longest the producer allows still fits, in bytes: 64 ASCII, and 32
	// two-byte runes.
	for _, ok := range []string{
		`INSERT INTO associate_qualifications (associate_id, name, valid_from, version, revoked) VALUES (repeat('a', 64), repeat('n', 64), '2026-12-02', 2, false)`,
		`INSERT INTO associate_qualifications (associate_id, name, valid_from, version, revoked) VALUES (repeat('é', 32), repeat('é', 32), '2026-12-02', 3, false)`,
		// A window may end the day it starts, and may be open; a tombstone carries none.
		`INSERT INTO associate_qualifications (associate_id, name, valid_from, valid_until, version, revoked) VALUES ('a', 'one-day', '2026-12-02', '2026-12-02', 2, false)`,
		`INSERT INTO associate_qualifications (associate_id, name, valid_from, version, revoked) VALUES ('a', 'open', '2026-12-02', 2, false)`,
		`INSERT INTO associate_qualifications (associate_id, name, version, revoked) VALUES ('a', 'tombstone', 2, true)`,
	} {
		if _, err := pool.Exec(ctx, ok); err != nil {
			t.Errorf("a row the contract allows was refused (%.60s): %v", ok, err)
		}
	}
	clearCopy(t)
}

// clearCopy empties the copy between the raw-SQL cases of one test.
func clearCopy(t *testing.T) {
	t.Helper()
	if _, err := testPool(t).Exec(context.Background(), "TRUNCATE associate_qualifications"); err != nil {
		t.Fatal(err)
	}
}

// Writers racing on one key leave the highest version, whatever the order.
func TestQualificationRepo_RacingWritersLeaveTheHighestVersion(t *testing.T) {
	repo := qualificationPool(t)
	ctx := context.Background()
	const writers = 12
	// Records are built here, on the test goroutine: a failure inside a writer
	// goroutine must come back as an error, never as a Fatal off the test goroutine.
	recs := make([]qualification.Record, 0, writers)
	for v := 2; v < 2+writers; v++ {
		recs = append(recs, grantRec(t, "EMP-1", "pick", "2026-12-01", "", v))
	}
	errs := make(chan error, writers) // buffered: no writer can block past the test's end
	for _, rec := range recs {
		go func() { _, err := repo.Save(ctx, rec); errs <- err }()
	}
	for range writers {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	got, _, _ := repo.Find(ctx, qualification.Key{AssociateId: "EMP-1", Name: "pick"})
	if got.Version != 1+writers {
		t.Fatalf("the copy holds version %d, want %d", got.Version, 1+writers)
	}
}

// The claim and the upsert share one transaction: a rolled-back unit of work
// releases the claim, so the redelivered message is applied again.
func TestQualificationConsumedEvents_ClaimRollsBackWithTheUnitOfWork(t *testing.T) {
	repo := qualificationPool(t)
	claims := NewQualificationConsumedEvents(mainPool)
	uow := NewUnitOfWork(mainPool)
	ctx := context.Background()
	boom := errors.New("boom")
	rec := grantRec(t, "EMP-1", "pick", "2026-12-01", "", 2)

	// Failures inside the callback are returned, never t.Fatal'd: a Goexit in the
	// middle of the transaction would leave its connection checked out and every
	// later test waiting for the pool.
	err := uow.Execute(ctx, func(ctx context.Context) error {
		if isNew, err := claims.MarkProcessed(ctx, "evt-1"); err != nil || !isNew {
			return fmt.Errorf("first claim = %v: %w", isNew, err)
		}
		if _, err := repo.Save(ctx, rec); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("Execute = %v, want the rollback cause", err)
	}
	if _, found, _ := repo.Find(ctx, rec.Key); found {
		t.Fatal("the rolled-back upsert is visible")
	}
	if isNew, err := claims.MarkProcessed(ctx, "evt-1"); err != nil || !isNew {
		t.Fatalf("claim after rollback = %v, %v; want a fresh claim", isNew, err)
	}
	if again, err := claims.MarkProcessed(ctx, "evt-1"); err != nil || again {
		t.Fatalf("second committed claim = %v, %v; want a duplicate", again, err)
	}
}

// The migration goes down and up again over existing rows' absence: the down
// file drops exactly the two new tables and the up file recreates them.
func TestQualificationMigrationDownAndUpAgain(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	_, thisFile, _, _ := runtime.Caller(0)
	dir := filepath.Join(filepath.Dir(thisFile), "..", "..", "..", "..", "migrations")
	for _, name := range []string{"000007_associate_qualifications.down.sql", "000007_associate_qualifications.up.sql"} {
		runMigrationFile(t, ctx, pool, filepath.Join(dir, name))
		present := tablesPresent(t, ctx, pool)
		wantPresent := name == "000007_associate_qualifications.up.sql"
		if present != wantPresent {
			t.Fatalf("after %s the qualification tables present = %v, want %v", name, present, wantPresent)
		}
	}
	// up, down, up: the re-created table carries its CHECKs again.
	if _, err := pool.Exec(ctx, `INSERT INTO associate_qualifications (associate_id, name, valid_from, version, revoked) VALUES ('a', repeat('n', 65), '2026-12-02', 2, false)`); err == nil {
		t.Error("after up, down, up a 65-byte name is accepted")
		clearCopy(t)
	}
}

func runMigrationFile(t *testing.T, ctx context.Context, pool *pgxpool.Pool, path string) {
	t.Helper()
	sql, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(sql), pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatalf("%s: %v", filepath.Base(path), err)
	}
}

func tablesPresent(t *testing.T, ctx context.Context, pool *pgxpool.Pool) bool {
	t.Helper()
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM information_schema.tables WHERE table_name IN ('associate_qualifications', 'qualification_consumed_events')`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n == 2
}

// A rejection by the data itself carries ports.ErrStoreRejected (the consumer
// parks it at once); a failure that is not the data's fault does not (it is
// retried). These run against the real server: the SQLSTATEs are Postgres's.
func TestQualificationRepo_ClassifiesWhatTheStoreRefuses(t *testing.T) {
	repo := qualificationPool(t)
	claims := NewQualificationConsumedEvents(mainPool)
	ctx := context.Background()
	long := qualification.Record{Key: qualification.Key{AssociateId: "EMP-1", Name: strings.Repeat("n", 65)}, ValidFrom: "2026-12-01", Version: 2}
	nul := qualification.Record{Key: qualification.Key{AssociateId: "EMP-1", Name: "fork\x00lift"}, ValidFrom: "2026-12-01", Version: 2}
	// A version above INTEGER never reaches the server: the driver refuses to
	// encode it, and qualification.Validate refuses it long before (MaxVersion).
	for label, rec := range map[string]qualification.Record{"a 65-byte name (23514)": long, "a NUL in the name (22021)": nul} {
		if _, err := repo.Save(ctx, rec); !errors.Is(err, ports.ErrStoreRejected) {
			t.Errorf("%s: Save err = %v, want ports.ErrStoreRejected", label, err)
		}
	}
	if _, err := claims.MarkProcessed(ctx, "evt\x00nul"); !errors.Is(err, ports.ErrStoreRejected) {
		t.Errorf("a NUL in the event id: MarkProcessed err = %v, want ports.ErrStoreRejected", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := repo.Save(cancelled, grantRec(t, "EMP-1", "pick", "2026-12-01", "", 2)); err == nil || errors.Is(err, ports.ErrStoreRejected) {
		t.Errorf("a cancelled context: Save err = %v, want a transient error that is not ErrStoreRejected", err)
	}
	if _, err := claims.MarkProcessed(cancelled, "evt-ok"); err == nil || errors.Is(err, ports.ErrStoreRejected) {
		t.Errorf("a cancelled context: MarkProcessed err = %v, want a transient error that is not ErrStoreRejected", err)
	}
}

// Two transactions race on one key, deterministically: A inserts version 3 and
// holds its transaction open; B saves version 2 and blocks on A's row; A commits
// only once Postgres reports B waiting on a lock. B's write is then refused by
// the store's own guard, so Save reports changed=false and the row stays at 3.
func TestQualificationRepo_ASaveThatLosesTheRaceReportsNoChange(t *testing.T) {
	repo := qualificationPool(t)
	uow := NewUnitOfWork(mainPool)
	ctx := context.Background()
	key := qualification.Key{AssociateId: "EMP-RACE", Name: "pick"}
	recA := grantRec(t, "EMP-RACE", "pick", "2026-12-01", "", 3)
	recB := grantRec(t, "EMP-RACE", "pick", "2026-01-01", "2026-01-02", 2)
	aInserted, release := make(chan struct{}), make(chan struct{})
	aDone, bDone := make(chan error, 1), make(chan error, 1)
	var bChanged bool
	go func() {
		aDone <- uow.Execute(ctx, func(ctx context.Context) error {
			if changed, err := repo.Save(ctx, recA); err != nil || !changed {
				return fmt.Errorf("A: changed=%v: %w", changed, err)
			}
			close(aInserted)
			<-release
			return nil
		})
	}()
	select {
	case <-aInserted:
	case err := <-aDone:
		t.Fatalf("A ended before inserting: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatal("A never inserted")
	}
	go func() {
		bDone <- uow.Execute(ctx, func(ctx context.Context) error {
			changed, err := repo.Save(ctx, recB)
			bChanged = changed
			return err
		})
	}()
	waitUntil(t, 30*time.Second, "B to wait on A's row lock", func() bool {
		var n int
		if err := mainPool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n > 0
	})
	close(release)
	for _, c := range []chan error{aDone, bDone} {
		select {
		case err := <-c:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(30 * time.Second):
			t.Fatal("a transaction never finished")
		}
	}
	if bChanged {
		t.Error("B (version 2) reported changed=true although A's version 3 won")
	}
	if got, _, _ := repo.Find(ctx, key); got.Version != 3 {
		t.Errorf("the row holds version %d, want 3", got.Version)
	}
}

// waitUntil polls cond until it holds or the deadline passes; nothing sleeps
// for a fixed time and hopes.
func waitUntil(t *testing.T, within time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// The column types of the copy are pinned: a day is a DATE (a timestamptz day
// moves with the session's time zone) and the instants carry their zone.
func TestQualificationColumnTypesArePinned(t *testing.T) {
	pool := testPool(t)
	rows, err := pool.Query(context.Background(), `SELECT table_name||'.'||column_name, data_type FROM information_schema.columns
		WHERE table_name IN ('associate_qualifications','qualification_consumed_events')`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	got := map[string]string{}
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			t.Fatal(err)
		}
		got[k] = v
	}
	want := map[string]string{
		"associate_qualifications.associate_id": "text", "associate_qualifications.name": "text",
		"associate_qualifications.valid_from": "date", "associate_qualifications.valid_until": "date",
		"associate_qualifications.version": "integer", "associate_qualifications.revoked": "boolean",
		"associate_qualifications.updated_at":        "timestamp with time zone",
		"qualification_consumed_events.event_id":     "text",
		"qualification_consumed_events.processed_at": "timestamp with time zone",
	}
	for k, w := range want {
		if got[k] != w {
			t.Errorf("%s is %q, want %q", k, got[k], w)
		}
	}
	if len(got) != len(want) {
		t.Errorf("columns %v, want exactly %v", got, want)
	}
}
