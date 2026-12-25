// Package decodeerr describes failures without quoting the data that caused
// them. Decode, validation and database error texts quote the payload, which
// here is employee data, and they end up in logs, spans and dead-letter headers.
package decodeerr

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	ce "github.com/cloudevents/sdk-go/v2/event"
	"github.com/jackc/pgx/v5/pgconn"
)

// Describe returns err's text, replaced by the failure's kind (and field or
// offset) when it is of a type known to quote the value it refused.
func Describe(err error) string {
	if err == nil {
		return ""
	}
	if s, ok := describeKnown(err); ok {
		return s
	}
	return err.Error()
}

func describeKnown(err error) (string, bool) {
	var (
		syntax *json.SyntaxError
		typed  *json.UnmarshalTypeError
		when   *time.ParseError
		pg     *pgconn.PgError
	)
	switch {
	case errors.As(err, &syntax):
		return fmt.Sprintf("invalid JSON at offset %d", syntax.Offset), true
	case errors.As(err, &typed):
		return fmt.Sprintf("JSON field %q has the wrong type, want %s (offset %d)", typed.Field, typed.Type, typed.Offset), true
	case errors.As(err, &when):
		return "a time value is not in the expected format", true
	case errors.As(err, &pg):
		return "postgres error, SQLSTATE " + pg.Code, true
	}
	return "", false
}

type safeError struct {
	msg   string
	cause error
}

func (e safeError) Error() string { return e.msg }

// Unwrap keeps errors.Is and errors.As working on the cause.
func (e safeError) Unwrap() error { return e.cause }

// Reason replaces cause's text with reason; errors.Is still matches cause.
func Reason(cause error, reason string) error { return safeError{msg: reason, cause: cause} }

// Safe is err with Describe's text.
func Safe(err error) error {
	if err == nil {
		return nil
	}
	return Reason(err, Describe(err))
}

// Envelope is the safe form of a CloudEvents envelope failure. The SDK's texts
// quote attribute values and raw bytes, so only known kinds are described.
func Envelope(err error) error {
	if s, ok := describeKnown(err); ok {
		return Reason(err, s)
	}
	return Reason(err, "the envelope could not be decoded or failed validation")
}

// Data explains why e's data did not decode into dst, by decoding it again with
// encoding/json. The SDK's own DataAs error quotes the whole payload, so it is
// deliberately not an argument here.
func Data(e ce.Event, dst any) error {
	err := json.Unmarshal(e.Data(), dst)
	if s, ok := describeKnown(err); ok {
		return errors.New(s)
	}
	return errors.New("data could not be decoded")
}
