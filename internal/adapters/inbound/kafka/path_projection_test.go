package kafka

// Consumer contract of the second warehouse-planning type this service reads,
// PathProjectionUpdated (ADR 0049), against the pinned producer spec.

import (
	"context"
	"slices"
	"testing"

	"github.com/claudioed/workforce-management/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/workforce-management/internal/adapters/outbound/memory"
	"github.com/claudioed/workforce-management/internal/application/usecases"
)

type allNew struct{}

func (allNew) MarkProcessed(context.Context, string) (bool, error) { return true, nil }

func projectionRecorder(store *memory.MoveRepo) *usecases.RecordProjection {
	return &usecases.RecordProjection{Store: store, Processed: allNew{}, Recommend: &usecases.RecommendMoves{
		Store: store, Plans: memory.NewShiftPlanRepo(),
	}}
}

func TestPinnedProjection_DecodesAndRequiresWhatTheConsumerNeeds(t *testing.T) {
	spec := loadPinnedWarehousePlanning(t)
	message := spec.Components.Messages["PathProjectionUpdated"]
	if got := spec.typeConst(t, "PathProjectionUpdated"); got != cloudevents.TypePathProjectionUpdated {
		t.Fatalf("type = %q", got)
	}
	if !slices.Contains(spec.channelMessages(t, LabourPlanTopic), "PathProjectionUpdated") {
		t.Fatal("PathProjectionUpdated is not documented on the consumed topic")
	}
	props, _ := spec.resolve(message.Payload)
	data, _ := props["data"].(map[string]any)
	_, required := spec.resolve(data)
	for _, field := range []string{"site_id", "path_id", "state", "backlog_units", "evaluated_at", "version"} {
		if !slices.Contains(required, field) {
			t.Errorf("producer does not require data.%s (required: %v)", field, required)
		}
	}
	if len(message.Examples) == 0 {
		t.Fatal("no examples")
	}
}

func TestProjectionConsumption(t *testing.T) {
	spec := loadPinnedWarehousePlanning(t)
	golden := spec.Components.Messages["PathProjectionUpdated"].Examples[0].Payload
	invalid := goldenBytesWith(t, golden, func(data map[string]any) { delete(data, "backlog_units") })
	wrongType := goldenBytesWith(t, golden, func(data map[string]any) { data["version"] = "x" })

	for _, c := range []struct {
		name         string
		raw          []byte
		on           bool
		stored, dead int
	}{
		{"applied when on", goldenBytes(t, golden), true, 1, 0},
		{"ignored when off", goldenBytes(t, golden), false, 0, 0},
		{"missing field dead-lettered when on", invalid, true, 0, 1},
		{"missing field ignored when off", invalid, false, 0, 0},
		{"wrong type dead-lettered when on", wrongType, true, 0, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			h, store := newHarness(t), memory.NewMoveRepo()
			if c.on {
				h.consumer.WithProjections(projectionRecorder(store))
			}
			if err := h.consumer.handleFetched(context.Background(), message(c.raw)); err != nil {
				t.Fatal(err)
			}
			got, err := store.ListProjections(context.Background(), "SIM1")
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != c.stored || len(h.dlq.written) != c.dead || len(h.reader.committed) != 1 || h.copy.saves != 0 {
				t.Fatalf("stored %d, dead %d, committed %d, saves %d", len(got), len(h.dlq.written), len(h.reader.committed), h.copy.saves)
			}
		})
	}
}
