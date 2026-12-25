package httpobs

import (
	"context"
	"log/slog"
	"net/http"
	"net/url"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/riandyrn/otelchi"
	otelchimetric "github.com/riandyrn/otelchi/metric"
)

// Probe paths: kept out of traces, RED metrics and request logs.
const (
	healthzPath = "/healthz"
	readyzPath  = "/readyz"
)

// unmatchedPath stands in for the path of a request that matches no route.
const unmatchedPath = "/unmatched"

type originalURLKey struct{}

// UseObservability installs the fleet's standard HTTP chain on r, in this
// order: RequestID, otelchi span, request duration, request log, panic
// recovery. Call it before registering routes.
//
// Paths here carry associate ids (/associates/{id}/...), and otelchi records
// the raw path on the span, so the span sees the route pattern instead; the
// real URL is put back before anything else runs.
func UseObservability(r chi.Router, routes chi.Routes, serviceName string, logger *slog.Logger) {
	r.Use(
		middleware.RequestID,
		redactURL(routes),
		otelchi.Middleware(serviceName, otelchi.WithChiRoutes(routes),
			otelchi.WithFilter(func(r *http.Request) bool { return !isProbe(r) })),
		restoreURL,
		skipProbes(otelchimetric.NewServerRequestDuration(otelchimetric.NewBaseConfig(serviceName))),
		skipProbes(RequestLogger(logger)),
		middleware.Recoverer,
	)
}

func redactURL(routes chi.Routes) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if isProbe(r) {
				next.ServeHTTP(w, r)
				return
			}
			path := unmatchedPath
			if rctx := chi.NewRouteContext(); routes.Match(rctx, r.Method, r.URL.Path) {
				path = rctx.RoutePattern()
			}
			safe := r.WithContext(context.WithValue(r.Context(), originalURLKey{}, r))
			safe.URL = &url.URL{Path: path}
			safe.RequestURI = path
			next.ServeHTTP(w, safe)
		})
	}
}

func restoreURL(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if original, ok := r.Context().Value(originalURLKey{}).(*http.Request); ok {
			r = r.WithContext(r.Context())
			r.URL, r.RequestURI = original.URL, original.RequestURI
		}
		next.ServeHTTP(w, r)
	})
}

func isProbe(r *http.Request) bool {
	return r.URL.Path == healthzPath || r.URL.Path == readyzPath
}

// skipProbes applies mw to every request except the probe paths.
func skipProbes(mw func(http.Handler) http.Handler) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		wrapped := mw(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if isProbe(r) {
				next.ServeHTTP(w, r)
				return
			}
			wrapped.ServeHTTP(w, r)
		})
	}
}
