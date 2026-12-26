package kafkacatalog

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// Every sink that records an unexpected error must keep database values and
// URL query strings out of the log line.
func TestCatalogueSinkNeverLogsRawErrorText(t *testing.T) {
	secretPG := fmt.Errorf("save: %w", &pgconn.PgError{Code: "22P02", Message: `invalid input syntax for type uuid: "SECRET-VALUE"`})
	secretURL := fmt.Errorf("call: %w", &url.Error{Op: "Get", URL: "http://upstream.test/x?token=SECRET-VALUE", Err: errors.New("refused")})
	sinks := []struct {
		name string
		log  func(error)
	}{
		{"catalogue background consumer", func(err error) { slog.Error("catalogue background consumer", "error", sanitizeErr(err)) }},
	}
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	for _, sink := range sinks {
		for _, err := range []error{secretPG, secretURL} {
			buf.Reset()
			sink.log(err)
			if got := buf.String(); got == "" || strings.Contains(got, "SECRET-VALUE") {
				t.Errorf("%s logged %q", sink.name, got)
			}
		}
	}
}
