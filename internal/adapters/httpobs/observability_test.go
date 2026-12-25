package httpobs_test

import (
	"bytes"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/claudioed/workforce-management/internal/adapters/httpobs"
)

func TestChainKeepsAssociateIdsOutAndSkipsProbes(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	var logs bytes.Buffer
	var seenID, seenQuery string
	r := chi.NewRouter()
	httpobs.UseObservability(r, r, "test", slog.New(slog.NewJSONHandler(&logs, nil)))
	ok := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }
	r.Get("/healthz", ok)
	r.Get("/readyz", ok)
	r.Get("/associates/{id}", func(w http.ResponseWriter, req *http.Request) {
		seenID, seenQuery = chi.URLParam(req, "id"), req.URL.RawQuery
	})

	for _, target := range []string{"/healthz", "/readyz", "/associates/EMP-1042?q=EMP-1042", "/nope/EMP-1042"} {
		r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, target, nil))
	}

	if seenID != "EMP-1042" || seenQuery != "q=EMP-1042" {
		t.Fatalf("handler saw id %q query %q, want the real URL", seenID, seenQuery)
	}
	spans := rec.Ended()
	if len(spans) != 2 {
		t.Fatalf("spans = %d, want 2 (probes excluded)", len(spans))
	}
	for _, s := range spans {
		if dump := fmt.Sprintf("%s %v", s.Name(), s.Attributes()); strings.Contains(dump, "EMP-1042") {
			t.Errorf("span carries the associate id: %s", dump)
		}
	}
	if out := logs.String(); strings.Contains(out, "EMP-1042") || strings.Count(out, "http request") != 2 {
		t.Errorf("logs: %s", out)
	}
}
