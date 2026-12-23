package http

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riandyrn/otelchi"
	otelchimetric "github.com/riandyrn/otelchi/metric"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/application/usecases"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// DefaultServiceName is the OTel service name this adapter reports when the
// caller does not override it (via OTEL_SERVICE_NAME).
const DefaultServiceName = "workforce-management"

// healthzPath is the liveness probe route the kubelet polls every few
// seconds; the observability middleware keeps it out of otelchi spans and
// the RED histogram so probe traffic never dominates traces or dashboards.
const healthzPath = "/healthz"

// Handler wires the Workforce Management use cases to chi routes.
type Handler struct {
	StartAssociateShift *usecases.StartAssociateShift
	CertifyAssociate    *usecases.CertifyAssociate
	ProposePathPlan     *usecases.ProposePathPlan
	CommitShiftPlan     *usecases.CommitShiftPlan
	AssignLabor         *usecases.AssignLabor
	StartBreak          *usecases.StartBreak
	EndBreak            *usecases.EndBreak
	GetStaffingGap      *usecases.GetStaffingGap
	EndAssociateShift   *usecases.EndAssociateShift

	// Catalogue validates every caller-supplied path_id against the
	// fleet's declared process-path catalogue before it is used to
	// propose/commit a plan or assign labor — see
	// fulfillment-execution's ADR-0017 and this service's own ADR-0013.
	// A nil Catalogue (only ever the case in older tests not yet
	// updated) skips validation rather than panicking, so this is
	// additive, not a required wiring change for every caller.
	// ports.PathCatalogue (not the concrete *pathcatalog.Catalogue) so
	// an alternative source (e.g. a Kafka-fed catalogue) can be wired
	// in without touching this struct.
	Catalogue ports.PathCatalogue

	// Readiness backs GET /readyz (ADR-0022 §graceful shutdown,
	// ported from order-management's ADR-0025): flipped to not-ready
	// as the FIRST step of the composition root's shutdown sequence,
	// before anything else stops. A nil Readiness (the Handler zero
	// value — every existing test) always reports ready.
	Readiness *Readiness

	// IdempotencyPool, when non-nil, wires RequireIdempotencyKey onto the
	// resource-creation POSTs (/shift-plans and
	// /associates/{id}/assignments, ADR-0027). It must be a real
	// *pgxpool.Pool because the middleware begins its own transaction that
	// the use case's UnitOfWork then joins. A nil pool means "no
	// transactional Postgres backing wired" (in-memory dev/test), and the
	// middleware is simply not applied.
	IdempotencyPool *pgxpool.Pool
}

// validatePathId checks pathId against h.Catalogue when one is wired
// in. Call this from every handler that accepts a caller-supplied
// path_id for a WRITE (propose/commit a plan, assign labor) — the
// read-only staffing-gap lookup also validates, since an unrecognized
// path_id there is a genuinely different failure than "no plan exists
// yet for this valid path."
func (h *Handler) validatePathId(pathId shared.PathId) error {
	if h.Catalogue == nil {
		return nil
	}
	_, err := h.Catalogue.Lookup(string(pathId))
	return err
}

// RouterOption customises NewRouter / NewReportsRouter. No options are
// defined today; the type is kept so existing call sites (and any future
// cross-cutting router configuration) do not need to change shape.
type RouterOption func(*routerOptions)

type routerOptions struct{}

// NewRouter builds the chi router for the Workforce Management REST API.
// A nil logger defaults to slog.Default(); an empty serviceName defaults to
// DefaultServiceName.
//
// Middleware order matters: otelchi runs first so a span exists (and the
// request context carries it) before RequestLogger emits its log line —
// that is what puts trace_id/span_id on request logs.
func NewRouter(h *Handler, logger *slog.Logger, serviceName string, opts ...RouterOption) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	if serviceName == "" {
		serviceName = DefaultServiceName
	}
	var o routerOptions
	for _, opt := range opts {
		opt(&o)
	}
	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	// WithChiRoutes makes span names the route pattern
	// (POST /associates/{id}/assignments) rather than the raw path, keeping
	// span-name cardinality bounded by the route table.
	// Probe endpoints (/healthz) fire every few seconds per pod; excluding them
	// from otelchi spans and the otelchimetric RED histogram keeps dashboards and
	// traces free of health-check noise.
	r.Use(otelchi.Middleware(serviceName, otelchi.WithChiRoutes(r),
		otelchi.WithFilter(func(r *http.Request) bool { return r.URL.Path != healthzPath })))
	requestDuration := otelchimetric.NewServerRequestDuration(otelchimetric.NewBaseConfig(serviceName))
	r.Use(func(next http.Handler) http.Handler {
		instrumented := requestDuration(next)
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.URL.Path == healthzPath {
				next.ServeHTTP(w, req)
				return
			}
			instrumented.ServeHTTP(w, req)
		})
	})
	r.Use(RequestLogger(logger))
	r.Use(middleware.Recoverer)
	r.Use(corsMiddleware())

	r.Get(healthzPath, h.healthz)
	r.Get("/readyz", h.handleReadyz)

	// EVERY POST sits behind RequireIdempotencyKey when an IdempotencyPool is
	// wired (fleet REST guideline 2.1, ADR-0027 as amended); route-scoped via
	// r.With, not r.Use. A nil pool (in-memory dev/test) leaves them
	// unprotected, matching every other optional Postgres-backed capability.
	idempotent := r.With()
	// The deprecated certification route answers `Deprecation: true` on EVERY
	// response, so the marker sits OUTSIDE the idempotency middleware: its own
	// 400 (missing key) and replays carry it too (ADR 0047).
	deprecatedIdempotent := r.With(deprecatedRoute)
	if h.IdempotencyPool != nil {
		idempotent = r.With(RequireIdempotencyKey(h.IdempotencyPool))
		deprecatedIdempotent = deprecatedIdempotent.With(RequireIdempotencyKey(h.IdempotencyPool))
	}
	idempotent.Post("/associates/{id}/shift-starts", h.startShift)
	// Deprecated (ADR 0047): workforce-scheduling owns the qualification
	// registry. Behaviour is unchanged until a later step answers 410.
	deprecatedIdempotent.Post("/associates/{id}/certifications", h.certify)
	idempotent.Post("/paths/{pathId}/plan-proposals", h.proposePathPlan)
	idempotent.Post("/shift-plans", h.commitShiftPlan)
	idempotent.Post("/associates/{id}/assignments", h.assignLabor)
	idempotent.Post("/associates/{id}/break-starts", h.startBreak)
	idempotent.Post("/associates/{id}/break-ends", h.endBreak)
	idempotent.Post("/associates/{id}/shift-ends", h.endShift)
	r.Get("/paths/{pathId}/staffing-gap", h.staffingGap)
	// Canonical route (ADR 0035): the path segment is the Site code, both the
	// plan lookup key and the associate scope.
	r.Get("/sites/{siteCode}/shifts/{shiftId}/staffing-gap", h.staffingGapForSiteShift)
	// Deprecated alias of the route above (same handler core and response
	// shape): buildingId is the legacy name of the plan key. Kept working,
	// announced with `Deprecation: true`, removed only by a later ADR.
	r.With(deprecatedRoute).Get("/buildings/{buildingId}/shifts/{shiftId}/staffing-gap", h.staffingGapForShift)

	return r
}

func (h *Handler) healthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{statusKey: "ok"})
}

// corsMiddleware allows the warehouse-console browser SPA (and this
// service's own future MFE remote dev origin) to call this API directly
// from the browser. No credentials (cookies) are ever needed here.
// CORS_ALLOWED_ORIGINS overrides the local-dev default (comma-separated)
// for staging/prod deployments.
func corsMiddleware() func(http.Handler) http.Handler {
	origins := []string{"http://localhost:5173", "http://localhost:5185"}
	if v := os.Getenv("CORS_ALLOWED_ORIGINS"); v != "" {
		origins = strings.Split(v, ",")
	}
	return cors.Handler(cors.Options{
		AllowedOrigins:   origins,
		AllowedMethods:   []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodDelete},
		AllowedHeaders:   []string{"Content-Type", "Authorization", IdempotencyKeyHeader},
		AllowCredentials: false,
		MaxAge:           300,
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// writeError writes an RFC 7807 (application/problem+json) error response.
// category is looked up from err (falling back to a status-keyed generic
// category); detail carries the existing dynamic err.Error() text; instance
// is the request path that produced the error.
//
// When the answer is being captured by the idempotency middleware (ADR 0044)
// the resolved category's replay class is MARKED on the capture recorder:
// that mark — not a status range or a slug list — is what the middleware
// reads to decide whether a refusal is stored (FINAL/OUTCOME) or the key is
// released (RETRYABLE).
func writeError(w http.ResponseWriter, r *http.Request, status int, err error) {
	cat := categoryFor(status, err)
	if cap, ok := w.(*captureRecorder); ok {
		cap.markedClass = cat.class
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(problemDetails{
		Type:     problemErrorsURIBase + "/" + cat.slug,
		Title:    cat.title,
		Status:   status,
		Detail:   err.Error(),
		Instance: r.URL.Path,
	})
}
