package kafka

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/claudioed/workforce-management/internal/domain/shared"
)

var sampledAt = time.Date(2026, 1, 2, 0, 4, 5, 0, time.FixedZone("BRT", -3*3600))

func TestPublisher_GoldenPathHeadcountSampled(t *testing.T) {
	fw := &fakeWriter{}
	p := NewPublisherWithWriter(fw, nil)
	p.newID = func() string { return "evt-fixed" }

	err := p.Publish(context.Background(), shared.NewPathHeadcountSampled(sampledAt, "WH1", "PACK", 3, 1, 7))
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	if len(fw.msgs) != 1 {
		t.Fatalf("messages = %d, want 1", len(fw.msgs))
	}
	const golden = `{"specversion":"1.0","id":"evt-fixed","source":"/warehouse/workforce-management","type":"com.warehouse.wes.workforce-management.assignment.PathHeadcountSampled","subject":"WH1/PACK","datacontenttype":"application/json","dataschema":"urn:warehouse:workforce-management:events:PathHeadcountSampled:v1","time":"2026-01-02T03:04:05Z","data":{"site_code":"WH1","path_id":"PACK","working_heads":3,"on_break_heads":1,"observed_at":"2026-01-02T03:04:05Z","version":7}}`
	if got := string(fw.msgs[0].Value); got != golden {
		t.Errorf("value mismatch\n got: %s\nwant: %s", got, golden)
	}
	if got := string(fw.msgs[0].Key); got != "WH1/PACK" {
		t.Errorf("key = %q, want WH1/PACK", got)
	}
	if strings.Contains(string(fw.msgs[0].Value), "associate_id") {
		t.Error("the head count must never carry an associate id")
	}
}

func TestAnalyticsPublisher_DoesNotCarryPathHeadcount(t *testing.T) {
	msgs, err := NewAnalyticsPublisherWithWriter(&fakeWriter{}, NewEventID).Encode(context.Background(),
		shared.NewPathHeadcountSampled(sampledAt, "WH1", "PACK", 1, 0, 1))
	if err != nil || len(msgs) != 0 {
		t.Fatalf("Encode = %d messages, %v; want none", len(msgs), err)
	}
}
