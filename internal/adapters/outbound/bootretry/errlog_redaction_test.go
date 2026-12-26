package bootretry

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// Every sink that records an unexpected error must keep database values and
// URL query strings out of the log line.
func TestBootRetryNeverLogsRawErrorText(t *testing.T) {
	secretPG := fmt.Errorf("save: %w", &pgconn.PgError{Code: "22P02", Message: `invalid input syntax for type uuid: "SECRET-VALUE"`})
	secretURL := fmt.Errorf("call: %w", &url.Error{Op: "Get", URL: "http://upstream.test/x?token=SECRET-VALUE", Err: errors.New("refused")})
	sinks := []struct {
		name string
		log  func(error)
	}{
		{"boot retry", func(err error) {
			calls := 0
			_ = RetryWithDelay(context.Background(), slog.Default(), "op", time.Millisecond, func() error {
				calls++
				if calls == 1 {
					return err
				}
				return nil
			})
		}},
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
