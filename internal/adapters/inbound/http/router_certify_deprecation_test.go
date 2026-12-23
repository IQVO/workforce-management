package http

import (
	"net/http"
	"testing"
)

// POST /associates/{id}/certifications is deprecated (ADR 0047): the
// qualification registry moved to workforce-scheduling. The route keeps working,
// unchanged, and every response of it -- errors included -- announces the
// deprecation; no other route does.
func TestCertifyRoute_AnswersDeprecationTrueOnEveryResponse(t *testing.T) {
	router := NewRouter(newTestHandler(), testLogger, "")
	start := doRequest(t, router, http.MethodPost, "/associates/assoc-1/shift-starts", startShiftRequest{Certifications: []string{"pack"}})
	if start.Code != http.StatusCreated {
		t.Fatalf("start shift: %d %s", start.Code, start.Body.String())
	}
	cases := []struct {
		label  string
		path   string
		body   any
		status int
	}{
		{"accepted", "/associates/assoc-1/certifications", certifyRequest{Certification: "hazmat"}, http.StatusNoContent},
		{"unknown associate", "/associates/ghost/certifications", certifyRequest{Certification: "hazmat"}, http.StatusNotFound},
		{"empty certification", "/associates/assoc-1/certifications", certifyRequest{Certification: ""}, http.StatusBadRequest},
	}
	for _, c := range cases {
		rec := doRequest(t, router, http.MethodPost, c.path, c.body)
		if rec.Code != c.status {
			t.Fatalf("%s: status %d %s, want %d", c.label, rec.Code, rec.Body.String(), c.status)
		}
		if got := rec.Header().Get("Deprecation"); got != "true" {
			t.Errorf("%s: Deprecation = %q, want true", c.label, got)
		}
	}
	if got := start.Header().Get("Deprecation"); got != "" {
		t.Errorf("POST shift-starts must not be marked deprecated, got Deprecation: %q", got)
	}
	assign := doRequest(t, router, http.MethodPost, "/associates/assoc-1/assignments", map[string]string{"pathId": "pack"})
	if got := assign.Header().Get("Deprecation"); got != "" {
		t.Errorf("POST assignments must not be marked deprecated, got Deprecation: %q", got)
	}
}
