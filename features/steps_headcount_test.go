package bdd

import (
	"context"
	"fmt"
	"strings"

	"github.com/cucumber/godog"

	outboundkafka "github.com/claudioed/workforce-management/internal/adapters/outbound/kafka"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// Steps of path_headcount.feature (ADR 0049).

func (w *world) samples() []shared.PathHeadcountSampled {
	w.h.published.mu.Lock()
	defer w.h.published.mu.Unlock()
	var out []shared.PathHeadcountSampled
	for _, e := range w.h.published.events {
		if s, ok := e.(shared.PathHeadcountSampled); ok {
			out = append(out, s)
		}
	}
	return out
}

func registerHeadcount(sc *godog.ScenarioContext, w *world) {
	var before int
	sc.Step(`^the head counts are sampled$`, func(ctx context.Context) error {
		before = len(w.samples())
		return w.h.sampler.Execute(ctx)
	})
	sc.Step(`^the sample of site "([^"]*)" path "([^"]*)" has (\d+) working and (\d+) on break at version (\d+)$`,
		func(site, path string, working, onBreak, version int) error {
			return expectSample(w.samples()[before:], shared.SiteCode(site), shared.PathId(path), [3]int{working, onBreak, version})
		})
	sc.Step(`^the last sampling pass published nothing$`, func() error { return expectCount(len(w.samples())-before, 0) })
	sc.Step(`^the last sampling pass published (\d+) samples$`, func(n int) error { return expectCount(len(w.samples())-before, n) })
	sc.Step(`^no head count sample was ever published$`, func() error { return expectCount(len(w.samples()), 0) })
	sc.Step(`^no published sample mentions "([^"]*)"$`, func(ctx context.Context, text string) error {
		return expectNoMention(ctx, w.samples(), text)
	})
}

// expectSample checks the pass's sample of (site, path): {working, onBreak, version}.
func expectSample(samples []shared.PathHeadcountSampled, site shared.SiteCode, path shared.PathId, want [3]int) error {
	for _, s := range samples {
		if s.SiteCode != site || s.PathId != path {
			continue
		}
		if got := [3]int{s.WorkingHeads, s.OnBreakHeads, int(s.Version)}; got != want {
			return fmt.Errorf("sample = %+v", s)
		}
		return nil
	}
	return fmt.Errorf("no sample for %s/%s in the last pass", site, path)
}

// expectNoMention encodes every sample as published and searches the bytes.
func expectNoMention(ctx context.Context, samples []shared.PathHeadcountSampled, text string) error {
	if len(samples) == 0 {
		return fmt.Errorf("nothing was sampled, the check is vacuous")
	}
	publisher := outboundkafka.NewPublisherWithWriter(nil, nil)
	for _, s := range samples {
		encoded, err := publisher.Encode(ctx, s)
		if err != nil {
			return err
		}
		for _, m := range encoded {
			if strings.Contains(string(m.Key)+string(m.Value), text) {
				return fmt.Errorf("sample leaks %q: %s", text, m.Value)
			}
		}
	}
	return nil
}

func expectCount(got, want int) error {
	if got != want {
		return fmt.Errorf("samples = %d, want %d", got, want)
	}
	return nil
}
