//go:build integration

package postgres

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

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
		if err := repo.Save(ctx, step.save); err != nil {
			t.Fatalf("%s: Save: %v", step.label, err)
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
	if err := repo.Save(ctx, revokeRec(t, "EMP-1", "pick", 5)); err != nil {
		t.Fatal(err)
	}
	if err := repo.Save(ctx, grantRec(t, "EMP-1", "pick", "2026-12-01", "", 3)); err != nil {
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
		if err := repo.Save(ctx, grantRec(t, "EMP-1", name, "2026-12-01", "", 2+i)); err != nil {
			t.Fatalf("Save %q: %v", name, err)
		}
	}
	if err := repo.Save(ctx, grantRec(t, "EMP-2", "pick", "2026-12-01", "", 2)); err != nil {
		t.Fatal(err)
	}
	if err := repo.Save(ctx, grantRec(t, "emp-1", "pick", "2026-12-01", "", 2)); err != nil {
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
	}
	for label, stmt := range cases {
		if _, err := pool.Exec(ctx, stmt); err == nil {
			t.Errorf("%s: the insert was accepted", label)
			_, _ = pool.Exec(ctx, "DELETE FROM associate_qualifications")
		}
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
		go func() { errs <- repo.Save(ctx, rec) }()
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

	err := uow.Execute(ctx, func(ctx context.Context) error {
		if isNew, err := claims.MarkProcessed(ctx, "evt-1"); err != nil || !isNew {
			t.Fatalf("first claim = %v, %v", isNew, err)
		}
		if err := repo.Save(ctx, rec); err != nil {
			t.Fatal(err)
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
