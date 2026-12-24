package http

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/claudioed/workforce-management/internal/adapters/outbound/memory"
)

var fuzzedPostRoutes = []string{
	"/associates/a-1/shift-starts",
	"/associates/a-1/certifications",
	"/paths/pick/plan-proposals",
	"/shift-plans",
	"/associates/a-1/assignments",
	"/associates/a-1/break-starts",
	"/associates/a-1/break-ends",
	"/associates/a-1/shift-ends",
}

// FuzzPostBodies: any request body on any POST route, with a valid Idempotency-Key, over the real
// use cases on in-memory repositories (which never fail), never panics and is never a 5xx: the
// body is either accepted or refused with a 4xx problem. A 5xx here would mean a client mistake
// escaped classification.
func FuzzPostBodies(f *testing.F) {
	f.Add(uint8(0), []byte(`{"certifications":["pack"],"siteCode":"WH1"}`))
	f.Add(uint8(0), []byte(`null`))
	f.Add(uint8(1), []byte(`{"certification":"hazmat"}`))
	f.Add(uint8(2), []byte(`{"siteCode":"WH1","charge":100,"plannedRate":10}`))
	f.Add(uint8(2), []byte(`{"siteCode":"WH1","shiftId":"s-1"}`))
	f.Add(uint8(3), []byte(`{"siteCode":"WH1","shiftId":"s-1","lines":[{"pathId":"pick","plannedHeads":2,"plannedRate":10,"plannedHours":8,"installedStations":4}]}`))
	f.Add(uint8(3), []byte(`{"siteCode":"WH1","buildingId":"B","shiftId":"s-1","lines":[]}`))
	f.Add(uint8(4), []byte(`{"pathId":"pick"}`))
	f.Add(uint8(5), []byte(`{}`))
	f.Add(uint8(6), []byte(`{}}`))
	f.Add(uint8(7), []byte(``))
	f.Fuzz(func(t *testing.T, routeIdx uint8, body []byte) {
		h := newTestHandler()
		// the labour-plan copy is wired in production; unwired it is a documented 500 (a wiring defect)
		h.ProposePathPlan.Requirements = memory.NewLabourRequirementRepo()
		router := NewRouter(h, testLogger, "")
		// a started associate, so a body that reaches the use case can also succeed
		seed := httptest.NewRequest(http.MethodPost, "/associates/a-1/shift-starts", bytes.NewReader([]byte(`{"certifications":["pick"]}`)))
		seed.Header.Set("Content-Type", "application/json")
		seed.Header.Set("Idempotency-Key", "seed-key-1")
		router.ServeHTTP(httptest.NewRecorder(), seed)

		path := fuzzedPostRoutes[int(routeIdx)%len(fuzzedPostRoutes)]
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "fuzz-key-1")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code >= 500 {
			t.Fatalf("POST %s with body %q answered %d: %s", path, body, rec.Code, rec.Body.String())
		}
	})
}
