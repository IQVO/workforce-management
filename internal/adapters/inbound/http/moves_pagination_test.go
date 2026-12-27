package http

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/claudioed/workforce-management/internal/adapters/outbound/clock"
	"github.com/claudioed/workforce-management/internal/adapters/outbound/memory"
	"github.com/claudioed/workforce-management/internal/application/usecases"
	"github.com/claudioed/workforce-management/internal/domain/moverecommendation"
)

func TestMoveRecommendationPages(t *testing.T) {
	store := memory.NewMoveRepo()
	at := time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC)
	for i, id := range []string{"c", "a", "b"} {
		created := at.Add(time.Duration(i/2) * time.Second) // c and a tie
		if err := store.Save(context.Background(), moverecommendation.Recommendation{
			ID: id, SiteCode: "WH1", ShiftId: "s1", CreatedAt: created, ExpiresAt: created,
			Status: moverecommendation.Accepted, DecidedAt: &created,
		}); err != nil {
			t.Fatal(err)
		}
	}
	router := NewRouter(&Handler{MoveRecommendations: &usecases.DecideRecommendation{Store: store, Clock: clock.System{}}},
		slog.New(slog.NewTextHandler(io.Discard, nil)), "")
	get := func(query string) (int, []string, string) {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/sites/WH1/shifts/s1/move-recommendations"+query, nil))
		var body struct {
			Items []struct {
				RecommendationId string `json:"recommendationId"`
			} `json:"items"`
			NextCursor string `json:"nextCursor"`
		}
		_ = json.Unmarshal(rec.Body.Bytes(), &body)
		var ids []string
		for _, item := range body.Items {
			ids = append(ids, item.RecommendationId)
		}
		return rec.Code, ids, body.NextCursor
	}

	var all []string
	cursor := ""
	for range 3 {
		code, ids, next := get("?limit=1&cursor=" + cursor)
		if code != http.StatusOK || len(ids) != 1 {
			t.Fatalf("page = %d %v", code, ids)
		}
		all = append(all, ids...)
		cursor = next
	}
	if cursor != "" || all[0] != "a" || all[1] != "c" || all[2] != "b" {
		t.Fatalf("order = %v, cursor %q", all, cursor)
	}
	for _, query := range []string{"?cursor=%1B", "?limit=0", "?offset=1"} {
		if code, _, _ := get(query); code != http.StatusBadRequest {
			t.Errorf("%s = %d", query, code)
		}
	}
}
