package usecases

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/workforce-management/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/workforce-management/internal/adapters/outbound/kafka"
	"github.com/claudioed/workforce-management/internal/adapters/outbound/memory"
	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/domain/assignment"
	"github.com/claudioed/workforce-management/internal/domain/associate"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

const svcMaxHours = 8.0

var (
	svcEpoch   = time.Date(2026, 2, 2, 6, 0, 0, 0, time.UTC)
	svcIds     = []shared.AssociateId{"a-1", "a-2"}
	svcGhost   = shared.AssociateId("ghost")
	svcCerts   = []shared.Certification{"pick", "pack", "hazmat"}
	svcSites   = []shared.SiteCode{"", "SITE-1", "SITE-2"}
	svcPaths   = []shared.PathId{"pick-01", "PICK", "pack", "UNKNOWN-9"}
	svcCertFor = map[shared.PathId]shared.Certification{
		// the catalogue's prefix family decides the certification; an undeclared path needs a
		// certification named like the path itself, which nobody in this model ever holds
		"pick-01": "pick", "PICK": "pick", "pack": "pack", "UNKNOWN-9": "UNKNOWN-9",
	}
	svcWireType = map[string]string{
		"AssociateShiftStarted": cloudevents.TypeAssociateShiftStarted,
		"AssociateShiftEnded":   cloudevents.TypeAssociateShiftEnded,
		"AssociateBreakStarted": cloudevents.TypeAssociateBreakStarted,
		"AssociateBreakEnded":   cloudevents.TypeAssociateBreakEnded,
		"AssociateCertified":    cloudevents.TypeAssociateCertified,
		"LaborAssigned":         cloudevents.TypeLaborAssigned,
		"LaborReassigned":       cloudevents.TypeLaborReassigned,
	}
)

// svcAssoc is the model of one associate across both aggregates: the roster entry (flags,
// hours, certifications, site, stored version) and the labour assignment (open path and its
// start, number of closed intervals).
type svcAssoc struct {
	onBreak, ended bool
	hours          float64
	certs          map[shared.Certification]bool
	site           shared.SiteCode
	version        int
	active         shared.PathId
	activeStart    time.Time
	closed         int
	hasAssignment  bool
}

// svcTee is the use cases' EventPublisher: it keeps the domain events and encodes them through
// the real analytics CloudEvents encoder, so the test can read type/subject off the wire bytes.
type svcTee struct {
	got     []shared.DomainEvent
	encoder *kafka.AnalyticsPublisher
}

func (p *svcTee) Publish(_ context.Context, evts ...shared.DomainEvent) error {
	p.got = append(p.got, evts...)
	return nil
}

type svcHarness struct {
	model   map[shared.AssociateId]*svcAssoc
	clock   *fixedClock
	repo    *memory.AssociateRepo
	assigns *memory.AssignmentRepo
	pub     *svcTee
	metrics *recordingLaborMetrics
	cov     *modelCoverage

	start   *StartAssociateShift
	certify *CertifyAssociate
	brk     *StartBreak
	unbrk   *EndBreak
	assign  *AssignLabor
	end     *EndAssociateShift
}

func newSvcHarness(cov *modelCoverage) *svcHarness {
	ids := 0
	h := &svcHarness{
		model:   map[shared.AssociateId]*svcAssoc{},
		clock:   &fixedClock{now: svcEpoch},
		repo:    memory.NewAssociateRepo(),
		metrics: &recordingLaborMetrics{},
		cov:     cov,
	}
	h.assigns = memory.NewAssignmentRepo().WithAssociates(h.repo)
	h.pub = &svcTee{encoder: kafka.NewAnalyticsPublisherWithWriter(nil, func() string { ids++; return "ce-" + strconv.Itoa(ids) })}
	h.start = &StartAssociateShift{Associates: h.repo, Events: h.pub, Clock: h.clock}
	h.certify = &CertifyAssociate{Associates: h.repo, Events: h.pub, Clock: h.clock}
	h.brk = &StartBreak{Associates: h.repo, Events: h.pub, Clock: h.clock}
	h.unbrk = &EndBreak{Associates: h.repo, Events: h.pub, Clock: h.clock}
	h.assign = &AssignLabor{Associates: h.repo, Assignments: h.assigns, Events: h.pub, Clock: h.clock,
		MaxHoursPerShift: svcMaxHours, Catalogue: testCatalogue(), Metrics: h.metrics}
	h.end = &EndAssociateShift{Associates: h.repo, Assignments: h.assigns, Events: h.pub, Clock: h.clock, MaxHoursPerShift: svcMaxHours}
	return h
}

// drawId draws a rostered-or-not associate, and (one time in eight) one nobody ever starts.
func (h *svcHarness) drawId(t *rapid.T) shared.AssociateId {
	if rapid.IntRange(0, 7).Draw(t, "ghost") == 0 {
		return svcGhost
	}
	return rapid.SampledFrom(svcIds).Draw(t, "id")
}

// advance moves the clock forward by 0, 30 min, 1 h, 3 h or 5 h, so an open assignment can
// cross the 8 h cap within a few steps.
func (h *svcHarness) advance(t *rapid.T) time.Time {
	step := rapid.SampledFrom([]time.Duration{0, 30 * time.Minute, time.Hour, 3 * time.Hour, 5 * time.Hour}).Draw(t, "clock")
	h.clock.now = h.clock.now.Add(step)
	return h.clock.now
}

// settle asserts the outcome the model predicts. On a refusal (want != nil) the error must be
// the documented one and nothing may be published; on success the model update is applied and
// exactly the expected events must have been published, with the expected CloudEvents
// type/subject on the wire. The repository state is compared by the invariant action.
func (h *svcHarness) settle(t *rapid.T, label string, got, want error, apply func(), events ...shared.DomainEvent) {
	switch {
	case want != nil && !errors.Is(got, want):
		t.Fatalf("%s: err = %v, want %v", label, got, want)
	case want == nil && got != nil:
		t.Fatalf("%s: unexpected error %v", label, got)
	case want == nil:
		apply()
	default:
		events = nil
	}
	h.cov.hit(label)
	h.checkPublished(t, label, events)
}

func (h *svcHarness) checkPublished(t *rapid.T, label string, want []shared.DomainEvent) {
	got := h.pub.got
	h.pub.got = nil
	if len(want) == 0 && len(got) == 0 {
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: published %#v, model %#v", label, got, want)
	}
	enc, err := h.pub.encoder.Encode(context.Background(), got...)
	if err != nil || len(enc) != len(want) {
		t.Fatalf("%s: encoded %d CloudEvents (err %v), want %d", label, len(enc), err, len(want))
	}
	for i, e := range enc {
		ev, err := cloudevents.Decode(e.Value)
		if err != nil {
			t.Fatalf("%s: event %d is not a CloudEvent: %v", label, i, err)
		}
		subject := string(svcSubject(want[i]))
		if ev.Type() != svcWireType[want[i].EventName()] || ev.Subject() != subject || string(e.Key) != subject {
			t.Fatalf("%s: wire event %d = (%s, %s, key %s), want (%s, %s)", label, i, ev.Type(), ev.Subject(), e.Key, svcWireType[want[i].EventName()], subject)
		}
	}
}

// svcSubject is the associate an expected event is about (the model builds only these kinds).
func svcSubject(e shared.DomainEvent) shared.AssociateId {
	switch ev := e.(type) {
	case shared.AssociateShiftStarted:
		return ev.AssociateId
	case shared.AssociateShiftEnded:
		return ev.AssociateId
	case shared.AssociateBreakStarted:
		return ev.AssociateId
	case shared.AssociateBreakEnded:
		return ev.AssociateId
	case shared.AssociateCertified:
		return ev.AssociateId
	case shared.LaborAssigned:
		return ev.AssociateId
	case shared.LaborReassigned:
		return ev.AssociateId
	}
	return ""
}

func (h *svcHarness) startShift(t *rapid.T) {
	id := rapid.SampledFrom(svcIds).Draw(t, "id") // the ghost is never rostered
	certs := rapid.SliceOfN(rapid.SampledFrom(svcCerts), 0, 3).Draw(t, "certs")
	site := rapid.SampledFrom(svcSites).Draw(t, "site")
	now := h.advance(t)
	prev, existed := h.model[id]
	label := "ok:start"
	if existed {
		label = "ok:restart"
		if prev.active != "" {
			label = "ok:restartWhileAssigned"
		}
	}
	shift, err := h.start.ExecuteAtSite(context.Background(), id, certs, site)
	h.settle(t, label, err, nil, func() {
		next := &svcAssoc{certs: map[shared.Certification]bool{}, site: site, version: 1}
		if existed {
			// a restart replaces the roster entry; the labour assignment is left as it was
			next.version, next.active, next.activeStart = prev.version+1, prev.active, prev.activeStart
			next.closed, next.hasAssignment = prev.closed, prev.hasAssignment
		}
		for _, c := range certs {
			next.certs[c] = true
		}
		h.model[id] = next
	}, shared.NewAssociateShiftStarted(now, id, certs).AtSite(site))
	if shift == nil || shift.AssociateId() != id || shift.SiteCode() != site || shift.HoursLogged() != 0 || shift.Ended() || shift.IsOnBreak() {
		t.Fatalf("StartAssociateShift returned %+v, want a fresh shift for %s at %q", shift, id, site)
	}
}

// predictRoster is the refusal every roster command shares: unknown associate, then ended shift.
func (h *svcHarness) predictRoster(id shared.AssociateId) (*svcAssoc, string, error) {
	a, ok := h.model[id]
	switch {
	case !ok:
		return nil, "err:notFound", ports.ErrNotFound
	case a.ended:
		return a, "err:ended", associate.ErrShiftEnded
	}
	return a, "", nil
}

func (h *svcHarness) certifyAssociate(t *rapid.T) {
	id, c := h.drawId(t), rapid.SampledFrom(svcCerts).Draw(t, "cert")
	now := h.advance(t)
	a, label, want := h.predictRoster(id)
	if want == nil {
		label = "ok:certify"
	}
	err := h.certify.Execute(context.Background(), id, c)
	h.settle(t, label, err, want, func() { a.certs[c] = true; a.version++ }, shared.NewAssociateCertified(now, id, c))
}

func (h *svcHarness) startBreak(t *rapid.T) {
	id := h.drawId(t)
	now := h.advance(t)
	a, label, want := h.predictRoster(id)
	switch {
	case want != nil:
	case a.onBreak:
		label, want = "err:alreadyOnBreak", associate.ErrAlreadyOnBreak
	default:
		label = "ok:startBreak"
	}
	err := h.brk.Execute(context.Background(), id)
	h.settle(t, label, err, want, func() { a.onBreak = true; a.version++ }, shared.NewAssociateBreakStarted(now, id))
}

func (h *svcHarness) endBreak(t *rapid.T) {
	id := h.drawId(t)
	now := h.advance(t)
	a, label, want := h.predictRoster(id)
	switch {
	case want != nil:
	case !a.onBreak:
		label, want = "err:notOnBreak", associate.ErrNotOnBreak
	default:
		label = "ok:endBreak"
	}
	err := h.unbrk.Execute(context.Background(), id)
	h.settle(t, label, err, want, func() { a.onBreak = false; a.version++ }, shared.NewAssociateBreakEnded(now, id))
}

// predictAssign restates AssignLabor's gates in the order the use case documents them.
func (h *svcHarness) predictAssign(id shared.AssociateId, path shared.PathId, now time.Time) (*svcAssoc, string, error) {
	a, label, want := h.predictRoster(id)
	switch {
	case want != nil:
		return a, label, want
	case a.onBreak:
		return a, "err:onBreak", associate.ErrOnBreak
	case !a.certs[svcCertFor[path]]:
		return a, "err:uncertified", assignment.ErrCertificationRequired
	case a.active != "" && a.hours+now.Sub(a.activeStart).Hours() > svcMaxHours:
		return a, "err:maxHoursOnReassign", associate.ErrMaxHoursExceeded
	case a.active != "":
		return a, "ok:reassign", nil
	}
	return a, "ok:assign", nil
}

var svcReasons = map[string]string{
	"err:notFound": ReasonAssociateNotFound, "err:ended": ReasonShiftEnded, "err:onBreak": ReasonOnBreak,
	"err:uncertified": ReasonUncertified, "err:maxHoursOnReassign": ReasonMaxHoursExceeded,
}

func (h *svcHarness) assignLabor(t *rapid.T) {
	id, path := h.drawId(t), rapid.SampledFrom(svcPaths).Draw(t, "path")
	in := shared.Initiator{}
	if rapid.Bool().Draw(t, "agent") {
		in, _ = shared.NewInitiator(shared.ViaA2A, "prop-1", "", "agent-1")
	}
	now := h.advance(t)
	a, label, want := h.predictAssign(id, path, now)
	var ev shared.DomainEvent = shared.NewLaborAssignedBy(now, id, path, in)
	if label == "ok:reassign" {
		ev = shared.NewLaborReassignedBy(now, id, a.active, path, in)
	}
	la, err := h.assign.ExecuteInitiatedBy(context.Background(), id, path, in)
	h.settle(t, label, err, want, func() {
		if a.active != "" {
			a.hours += now.Sub(a.activeStart).Hours()
			a.closed++
			a.version++ // the roster entry is saved only when hours were logged
		}
		a.active, a.activeStart, a.hasAssignment = path, now, true
	}, ev)
	h.checkAssignResult(t, la, err, path, label)
}

func (h *svcHarness) checkAssignResult(t *rapid.T, la *assignment.LaborAssignment, err error, path shared.PathId, label string) {
	m := h.metrics
	defer func() { m.accepted, m.rejected = nil, nil }()
	if err != nil {
		if n := len(m.rejected); la != nil || len(m.accepted) != 0 || n != 1 || m.rejected[0] != (rejectedCall{pathId: path, reason: svcReasons[label]}) {
			t.Fatalf("%s: returned %v, metrics accepted %v rejected %v, want nil and one rejection %q on %s", label, la, m.accepted, m.rejected, svcReasons[label], path)
		}
		return
	}
	if p, ok := la.ActivePathId(); !ok || p != path {
		t.Fatalf("%s: returned assignment active on (%q, %v), want %q", label, p, ok, path)
	}
	if len(m.rejected) != 0 || !slices.Equal(m.accepted, []shared.PathId{path}) {
		t.Fatalf("%s: metrics accepted %v rejected %v, want one acceptance on %s", label, m.accepted, m.rejected, path)
	}
}

func (h *svcHarness) endShift(t *rapid.T) {
	id := h.drawId(t)
	now := h.advance(t)
	a, ok := h.model[id]
	var label string
	var want error
	switch {
	case !ok:
		label, want = "err:notFound", ports.ErrNotFound
	case a.active != "" && a.hours+now.Sub(a.activeStart).Hours() > svcMaxHours:
		label, want = "err:maxHoursOnEnd", associate.ErrMaxHoursExceeded
	case a.ended:
		label = "ok:endAgain"
	case a.active != "":
		label = "ok:endClosingAssignment"
	default:
		label = "ok:end"
	}
	var events []shared.DomainEvent
	if label != "ok:endAgain" {
		var site shared.SiteCode // unknown for a ghost id: the event is never published then
		if ok {
			site = a.site
		}
		events = []shared.DomainEvent{shared.NewAssociateShiftEnded(now, id).AtSite(site)}
	}
	err := h.end.Execute(context.Background(), id)
	h.settle(t, label, err, want, func() {
		if a.active != "" {
			a.hours += now.Sub(a.activeStart).Hours()
			a.active, a.closed = "", a.closed+1
		}
		a.ended = true
		a.version++ // EndAssociateShift saves the roster entry even when it was already ended
	}, events...)
}

// check is the invariant: every associate in the repositories is exactly the model's, the
// active-head counts per path (and per path and site) equal the model's, and the hours never
// pass the cap.
func (h *svcHarness) check(t *rapid.T) {
	for _, id := range append([]shared.AssociateId{svcGhost}, svcIds...) {
		h.checkAssociate(t, id)
		h.checkAssignment(t, id)
	}
	for _, p := range svcPaths {
		h.checkCounts(t, p)
	}
}

func (h *svcHarness) checkAssociate(t *rapid.T, id shared.AssociateId) {
	a, ok := h.model[id]
	got, err := h.repo.FindByID(context.Background(), id)
	if !ok {
		if !errors.Is(err, ports.ErrNotFound) {
			t.Fatalf("FindByID(%s) = (%v, %v), want ErrNotFound", id, got, err)
		}
		return
	}
	if err != nil {
		t.Fatalf("FindByID(%s): %v", id, err)
	}
	certs := got.Certifications()
	slices.Sort(certs)
	var wantCerts []shared.Certification
	for _, c := range svcCerts {
		if a.certs[c] {
			wantCerts = append(wantCerts, c)
		}
	}
	slices.Sort(wantCerts)
	type row struct {
		OnBreak, Ended bool
		Hours          float64
		Certs          string
		Site           shared.SiteCode
		Version        int
	}
	gotRow := row{got.IsOnBreak(), got.Ended(), got.HoursLogged(), joinCerts(certs), got.SiteCode(), got.Version()}
	wantRow := row{a.onBreak, a.ended, a.hours, joinCerts(wantCerts), a.site, a.version}
	if gotRow != wantRow || got.HoursLogged() > svcMaxHours {
		t.Fatalf("stored %s = %+v, model %+v", id, gotRow, wantRow)
	}
}

func joinCerts(cs []shared.Certification) string {
	out := ""
	for _, c := range cs {
		out += string(c) + ","
	}
	return out
}

func (h *svcHarness) checkAssignment(t *rapid.T, id shared.AssociateId) {
	a := h.model[id]
	la, err := h.assigns.FindByAssociateID(context.Background(), id)
	if a == nil || !a.hasAssignment {
		if !errors.Is(err, ports.ErrNotFound) {
			t.Fatalf("assignment of %s = (%v, %v), want ErrNotFound", id, la, err)
		}
		return
	}
	if err != nil {
		t.Fatalf("assignment of %s: %v", id, err)
	}
	iv, active := la.ActiveInterval()
	if active != (a.active != "") || iv.PathId != a.active || (active && !iv.Start.Equal(a.activeStart)) || len(la.History()) != a.closed {
		t.Fatalf("assignment of %s = (active %v %+v, %d closed), model (%q from %v, %d closed)", id, active, iv, len(la.History()), a.active, a.activeStart, a.closed)
	}
}

func (h *svcHarness) checkCounts(t *rapid.T, p shared.PathId) {
	all, bySite := 0, map[shared.SiteCode]int{}
	for _, a := range h.model {
		if a.active != p {
			continue
		}
		all++
		if !a.ended && a.site != "" {
			bySite[a.site]++
		}
	}
	if got, err := h.assigns.CountActiveByPath(context.Background(), p); err != nil || got != all {
		t.Fatalf("CountActiveByPath(%s) = (%d, %v), model %d", p, got, err, all)
	}
	for _, s := range svcSites {
		if got, err := h.assigns.CountActiveByPathAtSite(context.Background(), p, s); err != nil || got != bySite[s] {
			t.Fatalf("CountActiveByPathAtSite(%s, %q) = (%d, %v), model %d", p, s, got, err, bySite[s])
		}
	}
}

func runRosterServiceModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		h := newSvcHarness(cov)
		cov.repeat(t, map[string]func(*rapid.T){
			"start":      h.startShift,
			"certify":    h.certifyAssociate,
			"startBreak": h.startBreak,
			"endBreak":   h.endBreak,
			"assign":     h.assignLabor,
			"end":        h.endShift,
		}, h.check, func() string { return "" })
	})
}

// TestRosterServiceModelProp: the roster use cases (StartAssociateShift incl. restart,
// CertifyAssociate, StartBreak, EndBreak, AssignLabor via the path catalogue, EndAssociateShift)
// run over the in-memory repositories against a per-associate model of both aggregates. Every
// command returns exactly the model's error (unknown associate, ended shift, on break, already
// on / not on break, uncertified, reassign or end past the 8 h cap) and a refused command
// publishes nothing and changes no stored state; an accepted one publishes exactly the model's
// domain events, which encode to CloudEvents of the model's type with the associate as subject
// and key; stored roster rows (flags, hours, certifications, site, version), assignments and the
// per-path / per-site active-head counts equal the model after every step; the labour metrics
// record one acceptance or one rejection with the mapped reason per AssignLabor call.
// Idempotency-Key replay is not modelled here: the guard is a Postgres-backed HTTP middleware
// with no in-memory store (see PBT.md).
func TestRosterServiceModelProp(t *testing.T) {
	runRosterServiceModel(t, nil)
}

// TestRosterServiceModelPropCoverage: every command ran and every accepted and refused outcome
// was reached. Three rapid.Check runs are pooled into one counter because the deepest outcomes
// (reassign or end past the cap, restart while assigned) need several steps on one associate.
func TestRosterServiceModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	for range 3 {
		runRosterServiceModel(t, cov)
	}
	cov.require(t, "ok:start", "ok:restart", "ok:restartWhileAssigned", "ok:certify", "ok:startBreak",
		"ok:endBreak", "ok:assign", "ok:reassign", "ok:end", "ok:endAgain", "ok:endClosingAssignment",
		"err:notFound", "err:ended", "err:alreadyOnBreak", "err:notOnBreak", "err:onBreak",
		"err:uncertified", "err:maxHoursOnReassign", "err:maxHoursOnEnd")
}
