package telemetry

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"unicode"
	"unicode/utf8"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// capturingHandler keeps every record the logger is given, so a test sees the
// attribute values themselves and not a rendering of them.
type capturingHandler struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *capturingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *capturingHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, r.Clone())
	return nil
}
func (h *capturingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *capturingHandler) WithGroup(string) slog.Handler      { return h }

// strings returns every string the record carries as an attribute value,
// slices of strings flattened, keyed by attribute name.
func (h *capturingHandler) strings(t *testing.T) map[string][]string {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.records) != 1 {
		t.Fatalf("logged %d records, want 1", len(h.records))
	}
	out := map[string][]string{}
	h.records[0].Attrs(func(a slog.Attr) bool {
		switch v := a.Value.Any().(type) {
		case string:
			out[a.Key] = append(out[a.Key], v)
		case []string:
			out[a.Key] = append(out[a.Key], v...)
		case error:
			out[a.Key] = append(out[a.Key], v.Error())
		default:
			t.Fatalf("attribute %s is a %T: only strings may carry user input", a.Key, v)
		}
		return true
	})
	return out
}

func observerWithCapture(t *testing.T) (*QualificationObserver, *capturingHandler) {
	t.Helper()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewManualReader())))
	t.Cleanup(func() { otel.SetMeterProvider(previous) })
	h := &capturingHandler{}
	o, err := NewQualificationObserver(slog.New(h))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = o.Close() })
	return o, h
}

// hostile is what an event or a table fed by events could hand the logger.
var hostile = []struct {
	label string
	value string
	// kept is a fragment of the value that must still be greppable afterwards.
	kept string
}{
	{"LF", "EMP-1\nlevel=ERROR forged", "EMP-1"},
	{"CR", "EMP-1\rforged", "EMP-1"},
	{"CRLF", "EMP-1\r\nforged", "EMP-1"},
	{"ANSI escape", "\x1b[31mEMP-1\x1b[0m", "EMP-1"},
	{"NUL and TAB", "EMP\x00-1\t", "EMP-1"},
	{"C1 NEL and U+2028", "EMP\u0085-1\u2028x", "EMP-1"},
	{"very long", strings.Repeat("n", 100000), "nnnn"},
	{"very long of 3-byte runes", strings.Repeat("é", 100000), "éé"},
	{"plain", "EMP-1", "EMP-1"},
}

func assertOneLineAndBounded(t *testing.T, what string, got []string, kept string) {
	t.Helper()
	if len(got) == 0 {
		t.Fatalf("%s was not logged", what)
	}
	for _, v := range got {
		for _, r := range v {
			if unicode.IsControl(r) || r == '\u2028' || r == '\u2029' {
				t.Errorf("%s reaches the logger with the control character %q: %q", what, r, v)
				break
			}
		}
		if n := utf8.RuneCountInString(v); n > maxLoggedRunes {
			t.Errorf("%s reaches the logger with %d runes, want at most %d", what, n, maxLoggedRunes)
		}
		if !strings.Contains(v, kept) {
			t.Errorf("%s = %q lost %q: the value must stay greppable", what, v, kept)
		}
	}
}

func TestCaseMismatchLogsOnlyBoundedControlFreeValues(t *testing.T) {
	for _, c := range hostile {
		t.Run(c.label, func(t *testing.T) {
			o, h := observerWithCapture(t)
			o.CaseMismatch(context.Background(), "EMP-1042", c.value, []string{c.value, "Pick"})

			got := h.strings(t)
			assertOneLineAndBounded(t, "required", got["required"], c.kept)
			assertOneLineAndBounded(t, "held", got["held"][:1], c.kept)
			if got["held"][1] != "Pick" {
				t.Errorf("a clean held name changed: %q", got["held"][1])
			}
			if len(got["associate_id"]) != 0 {
				t.Errorf("the associate id reaches the logger: %q", got["associate_id"])
			}
		})
		t.Run(c.label+" as associate id", func(t *testing.T) {
			o, h := observerWithCapture(t)
			o.CaseMismatch(context.Background(), shared.AssociateId(c.value), "pick", []string{"Pick"})
			if got := h.strings(t)["associate_id"]; len(got) != 0 {
				t.Errorf("the associate id reaches the logger: %q", got)
			}
		})
	}
}

func TestCopyReadFailedLogsOnlyBoundedControlFreeValues(t *testing.T) {
	for _, c := range hostile {
		t.Run(c.label+" as associate id", func(t *testing.T) {
			o, h := observerWithCapture(t)
			o.CopyReadFailed(context.Background(), shared.AssociateId(c.value), errors.New("connection refused"))
			got := h.strings(t)
			if len(got["associate_id"]) != 0 {
				t.Errorf("the associate id reaches the logger: %q", got["associate_id"])
			}
			if got["error"][0] != "connection refused" {
				t.Errorf("a clean error changed: %q", got["error"][0])
			}
		})
		t.Run(c.label+" as error", func(t *testing.T) {
			o, h := observerWithCapture(t)
			o.CopyReadFailed(context.Background(), "EMP-1042", errors.New(c.value))
			assertOneLineAndBounded(t, "error", h.strings(t)["error"], c.kept)
		})
	}
}

// The bound counts what is kept: control characters that are stripped do not
// use it up, and a value of exactly the bound is not cut.
func TestSanitizeLogBoundCountsKeptRunesAndMarksACut(t *testing.T) {
	exact := strings.Repeat("n", maxLoggedRunes)
	if got := sanitizeLog(exact); got != exact {
		t.Errorf("a value of exactly %d runes was changed", maxLoggedRunes)
	}
	if got := sanitizeLog(strings.Repeat("\n", 1000) + exact); got != exact {
		t.Errorf("stripped controls used up the bound: %d runes kept", utf8.RuneCountInString(got))
	}
	cut := sanitizeLog(exact + "x")
	if utf8.RuneCountInString(cut) != maxLoggedRunes || !strings.HasSuffix(cut, "\u2026") || !strings.HasPrefix(cut, "nnnn") {
		t.Errorf("a value one rune over the bound = %d runes ending %q, want the bound with an ellipsis", utf8.RuneCountInString(cut), cut[len(cut)-4:])
	}
}
