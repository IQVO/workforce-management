package associate

import (
	"errors"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/workforce-management/internal/domain/shared"
)

const propMaxHours = 12.0

var propEpoch = time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC)

// shiftModel is the reference model of one AssociateShift: three booleans, the hours and a
// certification set, advanced by the rules stated in the aggregate's doc comments.
type shiftModel struct {
	onBreak bool
	ended   bool
	hours   float64
	certs   map[shared.Certification]struct{}
	events  int
}

// shiftHarness drives the real aggregate and the model with the same actions.
type shiftHarness struct {
	sut *AssociateShift
	m   *shiftModel
	at  time.Time
}

func (h *shiftHarness) tick() time.Time {
	h.at = h.at.Add(time.Minute)
	return h.at
}

func (h *shiftHarness) want(t *rapid.T, action string, got, want error) {
	if !errors.Is(got, want) {
		t.Fatalf("%s: err = %v, want %v (model %+v)", action, got, want, *h.m)
	}
}

func (h *shiftHarness) certify(t *rapid.T) {
	c := shared.Certification(rapid.SampledFrom([]string{"pick", "pack", "hazmat", "stow"}).Draw(t, "cert"))
	err := h.sut.Certify(c, h.tick())
	if h.m.ended {
		h.want(t, "Certify", err, ErrShiftEnded)
		return
	}
	h.want(t, "Certify", err, nil)
	h.m.certs[c] = struct{}{}
	h.m.events++
}

func (h *shiftHarness) startBreak(t *rapid.T) {
	err := h.sut.StartBreak(h.tick())
	switch {
	case h.m.ended:
		h.want(t, "StartBreak", err, ErrShiftEnded)
	case h.m.onBreak:
		h.want(t, "StartBreak", err, ErrAlreadyOnBreak)
	default:
		h.want(t, "StartBreak", err, nil)
		h.m.onBreak = true
		h.m.events++
	}
}

func (h *shiftHarness) endBreak(t *rapid.T) {
	err := h.sut.EndBreak(h.tick())
	switch {
	case h.m.ended:
		h.want(t, "EndBreak", err, ErrShiftEnded)
	case !h.m.onBreak:
		h.want(t, "EndBreak", err, ErrNotOnBreak)
	default:
		h.want(t, "EndBreak", err, nil)
		h.m.onBreak = false
		h.m.events++
	}
}

func (h *shiftHarness) logHours(t *rapid.T) {
	hours := float64(rapid.IntRange(0, 40).Draw(t, "quarterHours")) / 4
	err := h.sut.LogHours(hours, propMaxHours)
	switch {
	case h.m.ended:
		h.want(t, "LogHours", err, ErrShiftEnded)
	case h.m.hours+hours > propMaxHours:
		h.want(t, "LogHours", err, ErrMaxHoursExceeded)
	default:
		h.want(t, "LogHours", err, nil)
		h.m.hours += hours
	}
}

func (h *shiftHarness) endShift(t *rapid.T) {
	h.sut.EndShift(h.tick())
	if !h.m.ended {
		h.m.events++
	}
	h.m.ended = true
}

func (h *shiftHarness) canBeAssigned(t *rapid.T) {
	err := h.sut.CanBeAssigned()
	switch {
	case h.m.ended:
		h.want(t, "CanBeAssigned", err, ErrShiftEnded)
	case h.m.onBreak:
		h.want(t, "CanBeAssigned", err, ErrOnBreak)
	default:
		h.want(t, "CanBeAssigned", err, nil)
	}
}

func (h *shiftHarness) check(t *rapid.T) {
	if h.sut.IsOnBreak() != h.m.onBreak || h.sut.Ended() != h.m.ended || h.sut.HoursLogged() != h.m.hours {
		t.Fatalf("state = (break %v, ended %v, hours %v), model %+v", h.sut.IsOnBreak(), h.sut.Ended(), h.sut.HoursLogged(), *h.m)
	}
	if h.sut.HoursLogged() > propMaxHours {
		t.Fatalf("hours logged %v exceed the %v cap", h.sut.HoursLogged(), propMaxHours)
	}
	if got := len(h.sut.Certifications()); got != len(h.m.certs) {
		t.Fatalf("%d certifications held, model has %d", got, len(h.m.certs))
	}
	for c := range h.m.certs {
		if !h.sut.HasCertification(c) {
			t.Fatalf("certification %q lost", c)
		}
	}
	// every accepted change raised exactly one event, nothing else did
	ev := h.sut.PullEvents()
	if len(ev) != h.m.events {
		t.Fatalf("%d events pulled, model expected %d", len(ev), h.m.events)
	}
	h.m.events = 0
	if again := h.sut.PullEvents(); len(again) != 0 {
		t.Fatalf("PullEvents did not clear: %d left", len(again))
	}
}

// TestAssociateShiftModelProp: any sequence of certify / break / hours / end-shift / assignability
// actions leaves the aggregate in the state of a three-flag reference model, rejects exactly the
// actions the model rejects (with the documented error), never exceeds the hours cap, and raises
// one event per accepted state change (ending twice raises one).
func TestAssociateShiftModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		certs := map[shared.Certification]struct{}{"pick": {}}
		h := &shiftHarness{
			sut: NewAssociateShift("a-1", []shared.Certification{"pick"}, propEpoch),
			m:   &shiftModel{certs: certs, events: 1}, // AssociateShiftStarted
			at:  propEpoch,
		}
		t.Repeat(map[string]func(*rapid.T){
			"certify":       h.certify,
			"startBreak":    h.startBreak,
			"endBreak":      h.endBreak,
			"logHours":      h.logHours,
			"endShift":      h.endShift,
			"canBeAssigned": h.canBeAssigned,
			"":              h.check,
		})
	})
}

// TestRehydrateRoundTripProp: Rehydrate restores exactly the persisted state, raises no event, and
// keeps the version it was handed.
func TestRehydrateRoundTripProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		onBreak, ended := rapid.Bool().Draw(t, "onBreak"), rapid.Bool().Draw(t, "ended")
		hours := float64(rapid.IntRange(0, 96).Draw(t, "hours")) / 4
		version := rapid.IntRange(1, 1000).Draw(t, "version")
		site := shared.NewSiteCode(rapid.StringMatching(`[ A-Z0-9]{0,6}`).Draw(t, "site"))
		certs := rapid.SliceOfDistinct(rapid.SampledFrom([]shared.Certification{"pick", "pack", "stow"}), func(c shared.Certification) shared.Certification { return c }).Draw(t, "certs")
		a := RehydrateAtSite("a-1", certs, onBreak, hours, ended, version, site)
		if a.IsOnBreak() != onBreak || a.Ended() != ended || a.HoursLogged() != hours || a.Version() != version || a.SiteCode() != site {
			t.Fatalf("rehydrated state differs from the persisted one")
		}
		if len(a.Certifications()) != len(certs) || len(a.PullEvents()) != 0 {
			t.Fatalf("certifications %d (want %d) or events raised on rehydrate", len(a.Certifications()), len(certs))
		}
	})
}
