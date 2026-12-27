package moverecommendation

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/claudioed/workforce-management/internal/domain/shared"
)

var (
	now    = time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC)
	cutoff = now.Add(time.Hour)
)

func ptr(v int) *int { return &v }

func risk(id shared.PathId, working, required int, at time.Time) Path {
	return Path{Working: working, Projection: Projection{
		SiteCode: "WH1", PathId: id, State: StateAtRisk, WorkingHeads: ptr(working), RequiredHeads: ptr(required),
		BacklogUnits: 50, EarliestAtRiskCutoff: &at, EvaluatedAt: now, Version: 1,
	}}
}

func ok(id shared.PathId, working, required, backlog int) Path {
	return Path{Working: working, Projection: Projection{
		SiteCode: "WH1", PathId: id, State: StateOK, WorkingHeads: ptr(working), RequiredHeads: ptr(required),
		BacklogUnits: backlog, EvaluatedAt: now, Version: 1,
	}}
}

func all(int) Eligible { return func(shared.PathId, shared.PathId) (int, error) { return 100, nil } }

func upTo(n int) Eligible { return func(shared.PathId, shared.PathId) (int, error) { return n, nil } }

func run(t *testing.T, eligible Eligible, live []Recommendation, paths ...Path) Outcome {
	t.Helper()
	out, err := Plan(now, paths, live, eligible)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func move(from, to shared.PathId, heads int) Proposal {
	return Proposal{From: from, To: to, Heads: heads, CutoffAt: cutoff}
}

func expect(t *testing.T, out Outcome, want ...Proposal) {
	t.Helper()
	if len(out.Propose) != len(want) || (len(want) > 0 && !reflect.DeepEqual(out.Propose, want)) {
		t.Fatalf("proposals = %+v, want %+v", out.Propose, want)
	}
}

func TestPlanBoundsHeadsByNeedSpareAndEligible(t *testing.T) {
	receiver := risk("PACK", 1, 4, cutoff) // needs 3
	cases := []struct {
		name     string
		donor    Path
		eligible int
		want     int
	}{
		{"need bounds", ok("PICK", 9, 0, 0), 100, 3},
		{"spare bounds", ok("PICK", 2, 0, 0), 100, 2},
		{"eligible bounds", ok("PICK", 9, 0, 0), 1, 1},
		{"requirement stays", ok("PICK", 5, 3, 9), 100, 2},
		{"one head stays while there is work", ok("PICK", 3, 0, 9), 100, 2},
		{"fewer people seen locally", Path{Working: 1, Projection: ok("PICK", 5, 0, 0).Projection}, 100, 1},
		{"nobody eligible", ok("PICK", 5, 0, 0), 0, 0},
		{"no spare", ok("PICK", 1, 0, 9), 100, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			out := run(t, upTo(c.eligible), nil, receiver, c.donor)
			if c.want == 0 {
				expect(t, out)
				return
			}
			expect(t, out, move("PICK", "PACK", c.want))
		})
	}
}

func TestPlanIgnoresUnusablePaths(t *testing.T) {
	donor, receiver := ok("PICK", 5, 0, 0), risk("PACK", 1, 3, cutoff)
	edit := func(p Path, f func(*Projection)) Path { f(&p.Projection); return p }
	for name, paths := range map[string][]Path{
		"stale donor":            {receiver, edit(donor, func(p *Projection) { p.State = "STALE" })},
		"at risk donor":          {receiver, edit(donor, func(p *Projection) { p.State = StateAtRisk })},
		"donor without required": {receiver, edit(donor, func(p *Projection) { p.RequiredHeads = nil })},
		"donor without working":  {receiver, edit(donor, func(p *Projection) { p.WorkingHeads = nil })},
		"old donor":              {receiver, edit(donor, func(p *Projection) { p.EvaluatedAt = now.Add(-TTL() - time.Second) })},
		"receiver ok":            {edit(receiver, func(p *Projection) { p.State = StateOK }), donor},
		"receiver no required":   {edit(receiver, func(p *Projection) { p.RequiredHeads = nil }), donor},
		"receiver no cutoff":     {edit(receiver, func(p *Projection) { p.EarliestAtRiskCutoff = nil }), donor},
		"old receiver":           {edit(receiver, func(p *Projection) { p.EvaluatedAt = now.Add(-TTL() - time.Second) }), donor},
		"receiver satisfied":     {risk("PACK", 3, 3, cutoff), donor},
	} {
		t.Run(name, func(t *testing.T) { expect(t, run(t, all(0), nil, paths...)) })
	}
	aged := edit(donor, func(p *Projection) { p.EvaluatedAt = now.Add(-TTL()) })
	expect(t, run(t, all(0), nil, receiver, aged), move("PICK", "PACK", 2))
}

func TestPlanOrdersReceiversByCutoffAndDonorsBySpare(t *testing.T) {
	out := run(t, all(0), nil,
		risk("SLAM", 0, 2, cutoff.Add(time.Hour)), risk("REBIN", 0, 3, cutoff),
		ok("PACK", 2, 0, 0), ok("PICK", 4, 0, 0))
	expect(t, out, move("PICK", "REBIN", 3),
		Proposal{From: "PACK", To: "SLAM", Heads: 2, CutoffAt: cutoff.Add(time.Hour)})

	// Equal cutoffs and equal spare fall back to the path id.
	out = run(t, all(0), nil, risk("SLAM", 0, 1, cutoff), risk("REBIN", 0, 1, cutoff), ok("PICK", 1, 0, 0), ok("PACK", 1, 0, 0))
	expect(t, out, move("PACK", "REBIN", 1), move("PICK", "SLAM", 1))
}

func rec(id string, status Status, heads int) Recommendation {
	return Recommendation{ID: id, From: "PICK", To: "PACK", Heads: heads, CutoffAt: cutoff,
		CreatedAt: now.Add(-time.Minute), ExpiresAt: now.Add(time.Minute), Status: status}
}

func TestPlanKeepsOrExpiresOpenRecommendations(t *testing.T) {
	donor, receiver := ok("PICK", 5, 0, 0), risk("PACK", 1, 3, cutoff)
	out := run(t, all(0), []Recommendation{rec("a", Proposed, 2)}, donor, receiver)
	if len(out.Expire) != 0 {
		t.Fatalf("expired a standing recommendation: %+v", out.Expire)
	}
	expect(t, out)

	// Spare and eligible exactly equal to the heads are enough.
	out = run(t, upTo(2), []Recommendation{rec("a", Proposed, 2)}, ok("PICK", 2, 0, 0), receiver)
	if len(out.Expire) != 0 {
		t.Fatalf("expired at the bound: %+v", out.Expire)
	}

	for name, c := range map[string]struct {
		eligible int
		paths    []Path
		want     []Proposal
	}{
		"less need":      {100, []Path{donor, risk("PACK", 2, 3, cutoff)}, []Proposal{move("PICK", "PACK", 1)}},
		"less spare":     {100, []Path{ok("PICK", 1, 0, 0), receiver}, []Proposal{move("PICK", "PACK", 1)}},
		"fewer eligible": {1, []Path{donor, receiver}, []Proposal{move("PICK", "PACK", 1)}},
		"cleared":        {100, []Path{donor, ok("PACK", 1, 1, 5)}, nil},
		"other cutoff":   {100, []Path{donor, risk("PACK", 1, 3, cutoff.Add(time.Minute))}, []Proposal{{From: "PICK", To: "PACK", Heads: 2, CutoffAt: cutoff.Add(time.Minute)}}},
	} {
		t.Run(name, func(t *testing.T) {
			out := run(t, upTo(c.eligible), []Recommendation{rec("a", Proposed, 2)}, c.paths...)
			if len(out.Expire) != 1 || out.Expire[0].ID != "a" {
				t.Fatalf("expire = %+v", out.Expire)
			}
			expect(t, out, c.want...)
		})
	}
}

func TestPlanRechecksOldestFirst(t *testing.T) {
	older, newer := rec("b", Proposed, 2), rec("a", Proposed, 2)
	older.CreatedAt = now.Add(-2 * time.Minute)
	out := run(t, all(0), []Recommendation{newer, older}, ok("PICK", 5, 0, 0), risk("PACK", 1, 3, cutoff))
	if len(out.Expire) != 1 || out.Expire[0].ID != "a" {
		t.Fatalf("expire = %+v", out.Expire)
	}
}

func TestPlanRespectsDecisions(t *testing.T) {
	donor, receiver := ok("PICK", 5, 0, 0), risk("PACK", 1, 4, cutoff)
	expect(t, run(t, all(0), []Recommendation{rec("a", Dismissed, 1)}, donor, receiver))
	expect(t, run(t, all(0), []Recommendation{rec("a", Accepted, 1)}, donor, receiver))
	// An accepted move keeps its heads reserved on both sides.
	out := run(t, all(0), []Recommendation{rec("a", Accepted, 2)}, donor, receiver, ok("REBIN", 4, 0, 0))
	expect(t, out, move("REBIN", "PACK", 1))
	out = run(t, all(0), []Recommendation{rec("a", Accepted, 4)}, donor, receiver, risk("SLAM", 0, 5, cutoff))
	expect(t, out, move("PICK", "SLAM", 1))
	// An expired one no longer counts.
	old := rec("a", Proposed, 2)
	old.ExpiresAt = now
	out = run(t, all(0), []Recommendation{old}, donor, receiver)
	expect(t, out, move("PICK", "PACK", 3))
	if len(out.Expire) != 0 {
		t.Fatalf("expire = %+v", out.Expire)
	}
}

func TestPlanReportsEligibilityErrors(t *testing.T) {
	boom := errors.New("boom")
	failing := func(shared.PathId, shared.PathId) (int, error) { return 0, boom }
	paths := []Path{ok("PICK", 5, 0, 0), risk("PACK", 1, 3, cutoff)}
	for _, live := range [][]Recommendation{nil, {rec("a", Proposed, 1)}} {
		if _, err := Plan(now, paths, live, failing); !errors.Is(err, boom) {
			t.Fatalf("err = %v", err)
		}
	}
}

func TestDecide(t *testing.T) {
	if TTL() != 10*time.Minute {
		t.Fatalf("TTL() = %v", TTL())
	}
	open := rec("a", Proposed, 1)
	got, err := open.Decide(Accepted, now)
	if err != nil || got.Status != Accepted || got.DecidedAt == nil || !got.DecidedAt.Equal(now) {
		t.Fatalf("got %+v, %v", got, err)
	}
	if _, err := got.Decide(Dismissed, now); !errors.Is(err, ErrNotOpen) {
		t.Fatalf("decided twice: %v", err)
	}
	if _, err := open.Decide(Accepted, open.ExpiresAt); !errors.Is(err, ErrNotOpen) {
		t.Fatalf("accepted at expiry: %v", err)
	}
	if got.StatusAt(open.ExpiresAt.Add(time.Hour)) != Accepted {
		t.Fatal("a decided recommendation never expires")
	}
}

func TestProjectionValidate(t *testing.T) {
	valid := ok("PICK", 0, 0, 0).Projection
	if err := valid.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*Projection){
		"site":     func(p *Projection) { p.SiteCode = "" },
		"path":     func(p *Projection) { p.PathId = "" },
		"state":    func(p *Projection) { p.State = "" },
		"version":  func(p *Projection) { p.Version = 0 },
		"time":     func(p *Projection) { p.EvaluatedAt = time.Time{} },
		"backlog":  func(p *Projection) { p.BacklogUnits = -1 },
		"working":  func(p *Projection) { p.WorkingHeads = ptr(-1) },
		"required": func(p *Projection) { p.RequiredHeads = ptr(-1) },
	} {
		p := valid
		edit(&p)
		if err := p.Validate(); !errors.Is(err, ErrInvalidProjection) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
