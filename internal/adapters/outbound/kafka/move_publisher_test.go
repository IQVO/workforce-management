package kafka

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// The golden bytes of LabourMoveRecommended: counts and paths, no associate.
func TestEncodeLabourMoveRecommended(t *testing.T) {
	p := NewPublisherWithWriter(nil, nil)
	p.newID = func() string { return "evt-1" }
	at := time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC)
	got, err := p.Encode(context.Background(), shared.NewLabourMoveRecommended(at, shared.LabourMove{
		RecommendationId: "rec-1", SiteCode: "WH1", ShiftId: "s1", FromPathId: "PICK", ToPathId: "PACK",
		Heads: 2, CutoffAt: at.Add(time.Hour), ExpiresAt: at.Add(10 * time.Minute),
	}))
	if err != nil || len(got) != 1 {
		t.Fatalf("encode = %v, %v", got, err)
	}
	var event map[string]any
	if err := json.Unmarshal(got[0].Value, &event); err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(event["data"])
	const want = `{"cutoff_at":"2026-01-01T09:00:00Z","expires_at":"2026-01-01T08:10:00Z","from_path_id":"PICK","heads":2,"recommendation_id":"rec-1","shift_id":"s1","site_code":"WH1","to_path_id":"PACK"}`
	if string(data) != want {
		t.Fatalf("data = %s", data)
	}
	for attr, want := range map[string]string{
		"type":       "com.warehouse.wes.workforce-management.moverecommendation.LabourMoveRecommended",
		"subject":    "WH1/s1",
		"source":     "/warehouse/workforce-management",
		"dataschema": "urn:warehouse:workforce-management:events:LabourMoveRecommended:v1",
	} {
		if event[attr] != want {
			t.Errorf("%s = %v", attr, event[attr])
		}
	}
	if string(got[0].Key) != "WH1/s1" || got[0].Topic != Topic {
		t.Fatalf("key %s topic %s", got[0].Key, got[0].Topic)
	}
}
