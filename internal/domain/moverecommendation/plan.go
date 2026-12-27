package moverecommendation

import (
	"cmp"
	"slices"
	"time"

	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// Path is one path of the current shift plan: its projection and the number of
// people this context itself sees working it now (not on break).
type Path struct {
	Projection Projection
	Working    int
}

// Eligible counts the people now working from whose qualifications allow to.
type Eligible func(from, to shared.PathId) (int, error)

// Proposal is one move the rule proposes.
type Proposal struct {
	From, To shared.PathId
	Heads    int
	CutoffAt time.Time
}

// Outcome is one run of the rule: the open recommendations that no longer
// hold, and the new proposals.
type Outcome struct {
	Expire  []Recommendation
	Propose []Proposal
}

type pair struct{ from, to shared.PathId }

// board tracks the heads already promised while the rule runs.
type board struct {
	now      time.Time
	paths    map[shared.PathId]Path
	out, in  map[shared.PathId]int
	taken    map[pair]bool
	eligible Eligible
}

// Plan applies ADR 0049 decision 2 to the paths of one shift. live are the
// shift's recommendations whose ExpiresAt is after now: accepted ones keep
// their heads reserved, and no pair with a live accepted or dismissed one is
// proposed again.
func Plan(now time.Time, paths []Path, live []Recommendation, eligible Eligible) (Outcome, error) {
	b := &board{
		now: now, eligible: eligible, paths: map[shared.PathId]Path{},
		out: map[shared.PathId]int{}, in: map[shared.PathId]int{}, taken: map[pair]bool{},
	}
	for _, p := range paths {
		b.paths[p.Projection.PathId] = p
	}
	var open []Recommendation
	for _, r := range live {
		switch r.StatusAt(now) {
		case Proposed:
			open = append(open, r)
		case Accepted:
			b.reserve(r.From, r.To, r.Heads)
		case Dismissed:
			b.taken[pair{r.From, r.To}] = true
		case Expired:
		}
	}
	expire, err := b.recheck(open)
	if err != nil {
		return Outcome{}, err
	}
	propose, err := b.propose()
	if err != nil {
		return Outcome{}, err
	}
	return Outcome{Expire: expire, Propose: propose}, nil
}

func (b *board) reserve(from, to shared.PathId, heads int) {
	b.out[from] += heads
	b.in[to] += heads
	b.taken[pair{from, to}] = true
}

// recheck keeps each open recommendation that the latest projections still
// support, oldest first, and returns the rest.
func (b *board) recheck(open []Recommendation) ([]Recommendation, error) {
	slices.SortFunc(open, func(x, y Recommendation) int {
		return cmp.Or(x.CreatedAt.Compare(y.CreatedAt), cmp.Compare(x.ID, y.ID))
	})
	var expire []Recommendation
	for _, r := range open {
		cutoff, ok := b.cutoff(r.To)
		if !ok || !cutoff.Equal(r.CutoffAt) || r.Heads > b.need(r.To) || r.Heads > b.spare(r.From) {
			expire = append(expire, r)
			continue
		}
		n, err := b.eligible(r.From, r.To)
		if err != nil {
			return nil, err
		}
		if r.Heads > n {
			expire = append(expire, r)
			continue
		}
		b.reserve(r.From, r.To, r.Heads)
	}
	return expire, nil
}

// propose fills each receiver, earliest cutoff first, from the donor with the
// largest spare first.
func (b *board) propose() ([]Proposal, error) {
	var out []Proposal
	for _, to := range b.receivers() {
		cutoff, _ := b.cutoff(to)
		for _, from := range b.donors() {
			need, spare := b.need(to), b.spare(from)
			if need < 1 {
				break
			}
			if spare < 1 || b.taken[pair{from, to}] {
				continue
			}
			eligible, err := b.eligible(from, to)
			if err != nil {
				return nil, err
			}
			if n := min(need, spare, eligible); n >= 1 {
				b.reserve(from, to, n)
				out = append(out, Proposal{From: from, To: to, Heads: n, CutoffAt: cutoff})
			}
		}
	}
	return out, nil
}

// usable is true for a current projection in state with both head counts.
func (b *board) usable(path shared.PathId, state string) (Path, bool) {
	p, ok := b.paths[path]
	pr := p.Projection
	ok = ok && pr.State == state && pr.WorkingHeads != nil && pr.RequiredHeads != nil &&
		b.now.Sub(pr.EvaluatedAt) <= TTL()
	return p, ok
}

// cutoff is the earliest at-risk cutoff of a receiver.
func (b *board) cutoff(path shared.PathId) (time.Time, bool) {
	p, ok := b.usable(path, StateAtRisk)
	if !ok || p.Projection.EarliestAtRiskCutoff == nil {
		return time.Time{}, false
	}
	return *p.Projection.EarliestAtRiskCutoff, true
}

// need is required minus working heads of a receiver, less what is promised.
func (b *board) need(path shared.PathId) int {
	p, ok := b.usable(path, StateAtRisk)
	if !ok {
		return 0
	}
	return *p.Projection.RequiredHeads - *p.Projection.WorkingHeads - b.in[path]
}

// spare is what a donor can give without going below its requirement, or below
// one head while it still has work.
func (b *board) spare(path shared.PathId) int {
	p, ok := b.usable(path, StateOK)
	if !ok {
		return 0
	}
	floor := 0
	if p.Projection.BacklogUnits > 0 {
		floor = 1
	}
	heads := min(*p.Projection.WorkingHeads, p.Working)
	return heads - max(*p.Projection.RequiredHeads, floor) - b.out[path]
}

func (b *board) receivers() []shared.PathId {
	var out []shared.PathId
	for id := range b.paths {
		if _, ok := b.cutoff(id); ok {
			out = append(out, id)
		}
	}
	slices.SortFunc(out, func(x, y shared.PathId) int {
		cx, _ := b.cutoff(x)
		cy, _ := b.cutoff(y)
		return cmp.Or(cx.Compare(cy), cmp.Compare(x, y))
	})
	return out
}

func (b *board) donors() []shared.PathId {
	var out []shared.PathId
	for id := range b.paths {
		if b.spare(id) >= 1 {
			out = append(out, id)
		}
	}
	slices.SortFunc(out, func(x, y shared.PathId) int {
		return cmp.Or(cmp.Compare(b.spare(y), b.spare(x)), cmp.Compare(x, y))
	})
	return out
}
