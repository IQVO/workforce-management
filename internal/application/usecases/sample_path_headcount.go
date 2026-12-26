package usecases

import (
	"cmp"
	"context"
	"slices"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// SamplePathHeadcount publishes one PathHeadcountSampled per (site, path) that
// has people on it, and one with zero heads after a path empties (ADR 0049).
// It reads and counts; it moves nobody.
type SamplePathHeadcount struct {
	Headcounts ports.PathHeadcounts
	Events     ports.EventPublisher
	Clock      ports.Clock
	// UnitOfWork brackets the versions and the published events atomically
	// (ADR 0016); nil = none.
	UnitOfWork ports.UnitOfWork
}

type headcountKey struct {
	site shared.SiteCode
	path shared.PathId
}

// Execute runs one sampling pass.
func (uc *SamplePathHeadcount) Execute(ctx context.Context) error {
	return atomically(ctx, uc.UnitOfWork, uc.sample)
}

func (uc *SamplePathHeadcount) sample(ctx context.Context) error {
	if err := uc.Headcounts.LockSampling(ctx); err != nil {
		return err
	}
	now := uc.Clock.Now()
	heads, err := uc.currentAndEmptied(ctx)
	if err != nil {
		return err
	}
	events := make([]shared.DomainEvent, 0, len(heads))
	for _, h := range heads {
		version, err := uc.Headcounts.RecordSample(ctx, h)
		if err != nil {
			return err
		}
		events = append(events, shared.NewPathHeadcountSampled(now, h.SiteCode, h.PathId, h.Working, h.OnBreak, version))
	}
	if len(events) == 0 {
		return nil
	}
	return uc.Events.Publish(ctx, events...)
}

// currentAndEmptied merges the current counts by canonical path id and adds a
// zero count for every key that had people at its last sample and has none now.
// The result is ordered by site, then path.
func (uc *SamplePathHeadcount) currentAndEmptied(ctx context.Context) ([]shared.PathHeadcount, error) {
	current, err := uc.Headcounts.CountByPath(ctx)
	if err != nil {
		return nil, err
	}
	last, err := uc.Headcounts.LastSampled(ctx)
	if err != nil {
		return nil, err
	}
	byKey := make(map[headcountKey]shared.PathHeadcount, len(current)+len(last))
	for _, h := range last {
		byKey[headcountKey{h.SiteCode, h.PathId}] = shared.PathHeadcount{SiteCode: h.SiteCode, PathId: h.PathId}
	}
	for _, h := range current {
		k := headcountKey{h.SiteCode, h.PathId.Canonical()}
		if k.site.IsUnscoped() || k.path == "" {
			continue
		}
		sum := byKey[k]
		byKey[k] = shared.PathHeadcount{SiteCode: k.site, PathId: k.path, Working: sum.Working + h.Working, OnBreak: sum.OnBreak + h.OnBreak}
	}
	out := make([]shared.PathHeadcount, 0, len(byKey))
	for _, h := range byKey {
		out = append(out, h)
	}
	slices.SortFunc(out, func(a, b shared.PathHeadcount) int {
		return cmp.Or(cmp.Compare(a.SiteCode, b.SiteCode), cmp.Compare(a.PathId, b.PathId))
	})
	return out, nil
}
