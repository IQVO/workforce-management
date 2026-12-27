package bdd

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/cucumber/godog"

	"github.com/claudioed/workforce-management/internal/domain/moverecommendation"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// Steps of move_recommendations.feature (ADR 0049 decision 2).

// seenEvents is the idempotency claim the consumer would make.
type seenEvents struct {
	mu   sync.Mutex
	seen map[string]bool
}

func (s *seenEvents) MarkProcessed(_ context.Context, id string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seen == nil {
		s.seen = map[string]bool{}
	}
	isNew := !s.seen[id]
	s.seen[id] = true
	return isNew, nil
}

func sequentialIDs() func() string {
	var n int
	return func() string {
		n++
		return fmt.Sprintf("rec-%d", n)
	}
}

type moveList struct {
	Items []struct {
		RecommendationId string `json:"recommendationId"`
		FromPathId       string `json:"fromPathId"`
		ToPathId         string `json:"toPathId"`
		Heads            int    `json:"heads"`
		Status           string `json:"status"`
	} `json:"items"`
}

const movesPath = "/sites/WH1/shifts/shift-1/move-recommendations"

func (w *world) moves(ctx context.Context) (moveList, error) {
	var list moveList
	if err := w.do(ctx, http.MethodGet, movesPath, nil); err != nil {
		return list, err
	}
	if err := w.expectStatus(http.StatusOK); err != nil {
		return list, err
	}
	return list, w.decodeLast(&list)
}

// projector feeds projections to the scenario's service, one version each.
func projector(w *world) func(context.Context, string, string, int, int, int) error {
	version := int64(0)
	return func(ctx context.Context, path, state string, working, required, backlog int) error {
		if w.h.projections == nil {
			return nil // the consumer ignores the type while the feature is off
		}
		version++
		now := w.h.clock.Now()
		cutoff := now.Add(time.Hour)
		p := moverecommendation.Projection{
			SiteCode: "WH1", PathId: shared.PathId(path), State: state, WorkingHeads: &working,
			RequiredHeads: &required, BacklogUnits: backlog, EvaluatedAt: now, Version: version,
		}
		if state == moverecommendation.StateAtRisk {
			p.EarliestAtRiskCutoff = &cutoff
		}
		_, err := w.h.projections.Execute(ctx, fmt.Sprintf("evt-%d", version), p)
		return err
	}
}

// expectMove checks the listed recommendation id.
func (w *world) expectMove(ctx context.Context, id string, heads int, from, to, status string) error {
	list, err := w.moves(ctx)
	if err != nil {
		return err
	}
	for _, m := range list.Items {
		if m.RecommendationId != id {
			continue
		}
		if m.Heads != heads || m.FromPathId != from || m.ToPathId != to || m.Status != status {
			return fmt.Errorf("recommendation = %+v", m)
		}
		return nil
	}
	return fmt.Errorf("no recommendation %q in %+v", id, list.Items)
}

func registerMoves(sc *godog.ScenarioContext, w *world) {
	project := projector(w)
	sc.Step(`^move recommendations are disabled$`, func() {
		w.movesOff = true
		w.rebuild()
	})
	sc.Step(`^path "([^"]*)" is projected OK with (\d+) working, (\d+) required and (\d+) backlog units$`,
		func(ctx context.Context, path string, working, required, backlog int) error {
			return project(ctx, path, moverecommendation.StateOK, working, required, backlog)
		})
	sc.Step(`^path "([^"]*)" is projected AT_RISK with (\d+) working, (\d+) required and (\d+) backlog units$`,
		func(ctx context.Context, path string, working, required, backlog int) error {
			return project(ctx, path, moverecommendation.StateAtRisk, working, required, backlog)
		})
	sc.Step(`^there are (\d+) move recommendations$`, func(ctx context.Context, n int) error {
		list, err := w.moves(ctx)
		if err == nil && len(list.Items) != n {
			err = fmt.Errorf("recommendations = %+v", list.Items)
		}
		return err
	})
	sc.Step(`^recommendation "([^"]*)" moves (\d+) heads from "([^"]*)" to "([^"]*)" and is ([A-Z]+)$`, w.expectMove)
	decide := func(kind string) func(context.Context, string) error {
		return func(ctx context.Context, id string) error {
			return w.do(ctx, http.MethodPost, movesPath+"/"+id+"/"+kind, nil)
		}
	}
	sc.Step(`^the supervisor accepts recommendation "([^"]*)"$`, decide("acceptances"))
	sc.Step(`^the supervisor dismisses recommendation "([^"]*)"$`, decide("dismissals"))
	sc.Step(`^(\d+) minutes pass$`, func(n int) { w.h.clock.now = w.h.clock.now.Add(time.Duration(n) * time.Minute) })
	sc.Step(`^the active heads on path "([^"]*)" are (\d+)$`, func(ctx context.Context, path string, n int) error {
		if err := w.do(ctx, http.MethodGet, "/sites/WH1/shifts/shift-1/staffing-gap", nil); err != nil {
			return err
		}
		var gaps struct {
			Items []staffingGapResult `json:"items"`
		}
		if err := w.decodeLast(&gaps); err != nil {
			return err
		}
		for _, g := range gaps.Items {
			if g.PathId == path && g.ActiveHeads == n {
				return nil
			}
		}
		return fmt.Errorf("gaps = %+v", gaps.Items)
	})
}
