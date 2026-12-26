package decodeerr_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	ce "github.com/cloudevents/sdk-go/v2/event"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/claudioed/workforce-management/internal/adapters/decodeerr"
)

func TestFailuresNeverQuoteTheValue(t *testing.T) {
	const secret = "EMP-1042"
	_, timeErr := time.Parse(time.RFC3339, secret)
	e := ce.New()
	e.SetID("1")
	if err := e.SetData(ce.ApplicationJSON, []byte(`{"n":"`+secret+`"}`)); err != nil {
		t.Fatal(err)
	}
	var dst struct {
		N int `json:"n"`
	}
	for name, got := range map[string]string{
		"data":     decodeerr.Data(e, &dst).Error(),
		"time":     decodeerr.Describe(timeErr),
		"postgres": decodeerr.Describe(fmt.Errorf("exec: %w", &pgconn.PgError{Code: "22007", Message: secret})),
		"envelope": decodeerr.Envelope(errors.New("bad " + secret)).Error(),
	} {
		if got == "" || strings.Contains(got, secret) {
			t.Errorf("%s: %q", name, got)
		}
	}
}

func TestSafeKeepsTheCause(t *testing.T) {
	cause := &pgconn.PgError{Code: "23514"}
	if !errors.Is(decodeerr.Safe(cause), cause) || decodeerr.Safe(nil) != nil {
		t.Fatal("Safe lost the cause or invented one")
	}
	if got := decodeerr.Describe(errors.New("connection refused")); got != "connection refused" {
		t.Fatalf("plain error changed: %q", got)
	}
}
