package usecases_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/workforce-management/internal/application/usecases"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

type fakeHeadcounts struct {
	current, last                      []shared.PathHeadcount
	lockErr, countErr, lastErr, recErr error
	recorded                           []shared.PathHeadcount
}

func (f *fakeHeadcounts) LockSampling(context.Context) error { return f.lockErr }

func (f *fakeHeadcounts) CountByPath(context.Context) ([]shared.PathHeadcount, error) {
	return f.current, f.countErr
}

func (f *fakeHeadcounts) LastSampled(context.Context) ([]shared.PathHeadcount, error) {
	return f.last, f.lastErr
}

func (f *fakeHeadcounts) RecordSample(_ context.Context, h shared.PathHeadcount) (int64, error) {
	f.recorded = append(f.recorded, h)
	return int64(len(f.recorded)), f.recErr
}

type capturedEvents struct{ events []shared.DomainEvent }

func (c *capturedEvents) Publish(_ context.Context, e ...shared.DomainEvent) error {
	c.events = append(c.events, e...)
	return nil
}

type stoppedClock struct{}

func (stoppedClock) Now() time.Time { return time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC) }

func TestSamplePathHeadcount_MergesByCanonicalPathAndZeroesEmptiedPaths(t *testing.T) {
	heads := &fakeHeadcounts{
		current: []shared.PathHeadcount{
			{SiteCode: "WH2", PathId: "pack", Working: 1},
			{SiteCode: "WH1", PathId: "pack", Working: 2, OnBreak: 1},
			{SiteCode: "WH1", PathId: " PACK ", Working: 1},
			{SiteCode: "", PathId: "pick", Working: 4},
			{SiteCode: "WH1", PathId: " ", Working: 4},
		},
		last: []shared.PathHeadcount{
			{SiteCode: "WH1", PathId: "PACK", Working: 9},
			{SiteCode: "WH1", PathId: "PICK", Working: 2},
		},
	}
	events := &capturedEvents{}
	uc := &usecases.SamplePathHeadcount{Headcounts: heads, Events: events, Clock: stoppedClock{}}

	if err := uc.Execute(context.Background()); err != nil {
		t.Fatalf("Execute: %v", err)
	}

	now := stoppedClock{}.Now()
	want := []shared.DomainEvent{
		shared.NewPathHeadcountSampled(now, "WH1", "PACK", 3, 1, 1),
		shared.NewPathHeadcountSampled(now, "WH1", "PICK", 0, 0, 2),
		shared.NewPathHeadcountSampled(now, "WH2", "PACK", 1, 0, 3),
	}
	if len(events.events) != len(want) {
		t.Fatalf("events = %+v, want %+v", events.events, want)
	}
	for i := range want {
		if events.events[i] != want[i] {
			t.Errorf("event %d = %+v, want %+v", i, events.events[i], want[i])
		}
	}
}

func TestSamplePathHeadcount_PublishesNothingWhenNobodyIsAssigned(t *testing.T) {
	events := &capturedEvents{}
	uc := &usecases.SamplePathHeadcount{Headcounts: &fakeHeadcounts{}, Events: events, Clock: stoppedClock{}}
	if err := uc.Execute(context.Background()); err != nil || len(events.events) != 0 {
		t.Fatalf("Execute = %v with %d events, want none", err, len(events.events))
	}
}

func TestSamplePathHeadcount_StopsOnStoreErrors(t *testing.T) {
	boom := errors.New("boom")
	one := []shared.PathHeadcount{{SiteCode: "WH1", PathId: "PACK", Working: 1}}
	for name, heads := range map[string]*fakeHeadcounts{
		"lock":   {lockErr: boom, current: one},
		"count":  {countErr: boom},
		"last":   {lastErr: boom, current: one},
		"record": {recErr: boom, current: one},
	} {
		events := &capturedEvents{}
		uc := &usecases.SamplePathHeadcount{Headcounts: heads, Events: events, Clock: stoppedClock{}}
		if err := uc.Execute(context.Background()); !errors.Is(err, boom) {
			t.Errorf("%s: err = %v, want boom", name, err)
		}
		if len(events.events) != 0 {
			t.Errorf("%s: published %d events after a failure", name, len(events.events))
		}
	}
}
