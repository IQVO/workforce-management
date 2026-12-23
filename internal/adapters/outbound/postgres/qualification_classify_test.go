package postgres

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/claudioed/workforce-management/internal/application/ports"
)

// Only the data's own refusals (SQLSTATE class 22, data exception, and class
// 23, integrity constraint violation) are permanent; everything else a database
// can say (connection loss, timeout, serialization failure, deadlock, failover,
// a cancelled context) is transient and must be retried by the consumer.
func TestClassifyStoreError(t *testing.T) {
	permanent := []string{"22000", "22001", "22003", "22021", "22P02", "23000", "23502", "23503", "23505", "23514"}
	transient := []string{"08000", "08006", "40001", "40P01", "53300", "57014", "57P01", "55P03", "42P01", "21000", "24000", "2", ""}
	for _, code := range permanent {
		err := classifyStoreError(&pgconn.PgError{Code: code})
		if !errors.Is(err, ports.ErrStoreRejected) {
			t.Errorf("SQLSTATE %s: %v, want ErrStoreRejected", code, err)
		}
	}
	for _, code := range transient {
		cause := &pgconn.PgError{Code: code}
		if err := classifyStoreError(cause); errors.Is(err, ports.ErrStoreRejected) || !errors.Is(err, cause) {
			t.Errorf("SQLSTATE %q: %v, want the error as it came, not ErrStoreRejected", code, err)
		}
	}
}

func TestClassifyStoreErrorKeepsTheCauseAndLeavesOtherErrorsAlone(t *testing.T) {
	cause := &pgconn.PgError{Code: "23514", Message: "violates check constraint"}
	wrapped := classifyStoreError(fmt.Errorf("exec: %w", cause))
	var got *pgconn.PgError
	if !errors.Is(wrapped, ports.ErrStoreRejected) || !errors.As(wrapped, &got) || got.Code != "23514" {
		t.Errorf("a wrapped class 23 error = %v, want ErrStoreRejected that still carries the PgError", wrapped)
	}
	plain := errors.New("connection reset by peer")
	if err := classifyStoreError(plain); !errors.Is(err, plain) || errors.Is(err, ports.ErrStoreRejected) {
		t.Errorf("a non-Postgres error = %v, want it returned unchanged and not rejected", err)
	}
	if err := classifyStoreError(nil); err != nil {
		t.Errorf("nil classified as %v", err)
	}
}
