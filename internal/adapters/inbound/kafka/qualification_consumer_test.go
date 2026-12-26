package kafka

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	segmentio "github.com/segmentio/kafka-go"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/application/usecases"
	"github.com/claudioed/workforce-management/internal/domain/qualification"
	"github.com/claudioed/workforce-management/internal/domain/shared"
)

// fakeQualificationCopy is a ports.QualificationCopy over a map that applies the
// store's own version guard, like the Postgres upsert does.
type fakeQualificationCopy struct {
	rows    map[qualification.Key]qualification.Record
	saveErr error
	// failFirst, when positive, makes only the first failFirst saves fail with
	// saveErr: the database comes back after that many attempts.
	failFirst int
	// unchanged makes every save a no-op the store's guard refused (a lost race).
	unchanged bool
	// beforeSave, when set, runs at the start of every save with its number.
	beforeSave func(n int)
	saves      int
}

func (f *fakeQualificationCopy) Find(_ context.Context, key qualification.Key) (qualification.Record, bool, error) {
	r, ok := f.rows[key]
	return r, ok, nil
}

func (f *fakeQualificationCopy) Save(_ context.Context, r qualification.Record) (bool, error) {
	f.saves++
	if f.beforeSave != nil {
		f.beforeSave(f.saves)
	}
	if f.saveErr != nil && (f.failFirst == 0 || f.saves <= f.failFirst) {
		return false, f.saveErr
	}
	if f.unchanged {
		return false, nil
	}
	if stored, ok := f.rows[r.Key]; ok && !r.Supersedes(stored, ok) {
		return false, nil
	}
	f.rows[r.Key] = r
	return true, nil
}

func (f *fakeQualificationCopy) ListByAssociate(_ context.Context, id shared.AssociateId) ([]qualification.Record, error) {
	var out []qualification.Record
	for k, r := range f.rows {
		if k.AssociateId == id {
			out = append(out, r)
		}
	}
	return out, nil
}

// recordingQualificationObserver remembers what the consumer reported.
type recordingQualificationObserver struct {
	outcomes []string
	applied  []time.Time
}

func (o *recordingQualificationObserver) CaseMismatch(context.Context, shared.AssociateId, string, []string) {
}
func (o *recordingQualificationObserver) GateSource(context.Context, string) {}
func (o *recordingQualificationObserver) CopyReadFailed(context.Context, shared.AssociateId, error) {
}
func (o *recordingQualificationObserver) MessageHandled(_ context.Context, outcome string) {
	o.outcomes = append(o.outcomes, outcome)
}
func (o *recordingQualificationObserver) Applied(_ context.Context, at time.Time) {
	o.applied = append(o.applied, at)
}

type qualificationHarness struct {
	consumer *QualificationConsumer
	reader   *fakeReader
	dlq      *fakeDLQ
	copy     *fakeQualificationCopy
	observer *recordingQualificationObserver
}

var applyInstant = time.Date(2026, 12, 2, 9, 30, 0, 0, time.UTC)

func newQualificationHarness(t *testing.T) *qualificationHarness {
	t.Helper()
	h := &qualificationHarness{reader: &fakeReader{}, dlq: &fakeDLQ{}, copy: &fakeQualificationCopy{rows: map[qualification.Key]qualification.Record{}}, observer: &recordingQualificationObserver{}}
	claims := &fakeClaims{seen: map[string]bool{}}
	record := &usecases.RecordQualification{Qualifications: h.copy, Processed: claims, UnitOfWork: fakeUnitOfWork{claims: claims}}
	h.consumer = newQualificationConsumer(h.reader, h.dlq, record, h.observer, slog.New(slog.NewTextHandler(io.Discard, nil)))
	h.consumer.now = func() time.Time { return applyInstant }
	h.consumer.retryInitial, h.consumer.retryMax = time.Millisecond, 2*time.Millisecond
	return h
}

// handleWithin is handle under a deadline, so a consumer that retries a message
// it should have parked (or parks one it should have retried) fails by name
// instead of hanging the package.
func (h *qualificationHarness) handleWithin(t *testing.T, raw []byte) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return h.consumer.handleFetched(ctx, qualificationMessageOf(raw))
}

func (h *qualificationHarness) handle(t *testing.T, raw []byte) {
	t.Helper()
	if err := h.consumer.handleFetched(context.Background(), qualificationMessageOf(raw)); err != nil {
		t.Fatal(err)
	}
}

func qualificationMessageOf(value []byte) segmentio.Message {
	return segmentio.Message{Topic: QualificationTopic, Key: []byte("EMP-1042"), Value: value}
}

// edited decodes a golden event, lets edit change it and encodes it again.
func edited(t *testing.T, raw []byte, edit func(ev, data map[string]any)) []byte {
	t.Helper()
	var ev map[string]any
	if err := json.Unmarshal(raw, &ev); err != nil {
		t.Fatal(err)
	}
	data, _ := ev["data"].(map[string]any)
	edit(ev, data)
	out, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// rawName replaces the qualification of a golden event by bytes JSON would not
// let a Go string carry: json.Marshal turns them into U+FFFD, so the value is
// spliced into the encoded message as text.
func rawName(t *testing.T, raw []byte, name string) []byte {
	t.Helper()
	marked := edited(t, raw, func(_, d map[string]any) { d["qualification"] = "@@NAME@@" })
	return bytes.Replace(marked, []byte("@@NAME@@"), []byte(name), 1)
}

// withAssociate gives a golden event another associate id, the subject
// following it, so only the id's own shape is in question.
func withAssociate(t *testing.T, raw []byte, id string) []byte {
	t.Helper()
	return edited(t, raw, func(ev, d map[string]any) { ev["subject"] = id; d["associate_id"] = id })
}

func withID(id string, version int) func(ev, data map[string]any) {
	return func(ev, data map[string]any) { ev["id"] = id; data["version"] = version }
}

func key(name string) qualification.Key {
	return qualification.Key{AssociateId: "EMP-1042", Name: name}
}

// Each golden message lands in the copy: the window of a grant, the open end of
// a grant without valid_until, and a revocation without a window.
func TestQualificationConsumer_AppliesEachGoldenMessage(t *testing.T) {
	granted, noExpiry, renewed, revoked := qualificationGoldens(t)
	cases := []struct {
		label string
		raw   []byte
		want  qualification.Record
	}{
		{"granted", granted, qualification.Record{Key: key("forklift"), ValidFrom: "2026-12-01", ValidUntil: "2027-11-30", Version: 2}},
		{"no expiry, name with non-ASCII letters", noExpiry, qualification.Record{Key: key("Pick-Ünï"), ValidFrom: "2026-12-01", Version: 3}},
		{"renewed", renewed, qualification.Record{Key: key("forklift"), ValidFrom: "2026-12-01", ValidUntil: "2028-11-30", Version: 4}},
		{"revoked", revoked, qualification.Record{Key: key("Pick-Ünï"), Version: 5, Revoked: true}},
	}
	for _, c := range cases {
		t.Run(c.label, func(t *testing.T) {
			h := newQualificationHarness(t)
			h.handle(t, c.raw)
			if got := h.copy.rows[c.want.Key]; got != c.want {
				t.Fatalf("copy = %+v, want %+v", got, c.want)
			}
			if len(h.reader.committed) != 1 || len(h.dlq.written) != 0 {
				t.Fatalf("committed %d, dead-lettered %d; want 1 and 0", len(h.reader.committed), len(h.dlq.written))
			}
		})
	}
}

// The producer's version belongs to the whole profile; per name the highest wins,
// a renewal replaces the window, and late old events change nothing.
func TestQualificationConsumer_KeepsTheHighestVersionPerName(t *testing.T) {
	granted, _, renewed, revoked := qualificationGoldens(t)
	h := newQualificationHarness(t)
	h.handle(t, renewed)                                     // v4 first
	h.handle(t, granted)                                     // v2 late: stale
	h.handle(t, edited(t, granted, withID("late-equal", 4))) // equal version: stale
	h.handle(t, edited(t, granted, withID("higher", 6)))     // higher: applied (window of the granted example)
	h.handle(t, revoked)                                     // another name, v5: a tombstone (never seen its grant)
	if got := h.copy.rows[key("forklift")]; got.Version != 6 || got.ValidUntil != "2027-11-30" {
		t.Fatalf("forklift = %+v, want version 6 with the window of the v6 event", got)
	}
	want := []string{usecases.OutcomeApplied, usecases.OutcomeStale, usecases.OutcomeStale, usecases.OutcomeApplied, usecases.OutcomeTombstoned}
	if !slices.Equal(h.observer.outcomes, want) {
		t.Fatalf("outcomes %v, want %v", h.observer.outcomes, want)
	}
}

// A revocation before its grant is a tombstone; a lower or equal grant is refused,
// a higher one re-grants.
func TestQualificationConsumer_ARevokeFirstIsATombstone(t *testing.T) {
	_, noExpiry, _, revoked := qualificationGoldens(t)
	h := newQualificationHarness(t)
	h.handle(t, revoked)  // v5, never saw the grant
	h.handle(t, noExpiry) // v3 grant arrives late
	if got := h.copy.rows[key("Pick-Ünï")]; !got.Revoked || got.Version != 5 {
		t.Fatalf("copy = %+v, want the tombstone at version 5", got)
	}
	h.handle(t, edited(t, noExpiry, withID("equal", 5))) // equal to the tombstone
	if got := h.copy.rows[key("Pick-Ünï")]; !got.Revoked {
		t.Fatalf("a grant at the tombstone's version brought the qualification back: %+v", got)
	}
	h.handle(t, edited(t, noExpiry, withID("higher", 6)))
	if got := h.copy.rows[key("Pick-Ünï")]; got.Revoked || got.Version != 6 {
		t.Fatalf("copy = %+v, want the grant at version 6", got)
	}
	want := []string{usecases.OutcomeTombstoned, usecases.OutcomeStale, usecases.OutcomeStale, usecases.OutcomeApplied}
	if !slices.Equal(h.observer.outcomes, want) {
		t.Fatalf("outcomes %v, want %v", h.observer.outcomes, want)
	}
}

// Names are stored exactly as published and case-distinct names are distinct rows.
func TestQualificationConsumer_NamesAreNeverFolded(t *testing.T) {
	g, _, _, _ := qualificationGoldens(t)
	h := newQualificationHarness(t)
	for i, name := range []string{"pick", "Pick", "PICK", " pick", "Pick-Ünï"} {
		h.handle(t, edited(t, g, func(ev, data map[string]any) {
			ev["id"] = "id-" + string(rune('a'+i))
			data["qualification"] = name
		}))
	}
	if len(h.copy.rows) != 5 {
		t.Fatalf("the copy holds %d rows, want 5 distinct names", len(h.copy.rows))
	}
	for _, name := range []string{"pick", "Pick", "PICK", " pick", "Pick-Ünï"} {
		if _, ok := h.copy.rows[key(name)]; !ok {
			t.Errorf("no row for %q", name)
		}
	}
}

func TestQualificationConsumer_IgnoresEveryOtherType(t *testing.T) {
	s := loadPinnedScheduling(t)
	h := newQualificationHarness(t)
	h.handle(t, s.example(t, "ShiftScheduled", "scheduled"))
	_, _, _, rev := qualificationGoldens(t)
	h.handle(t, edited(t, rev, func(ev, _ map[string]any) {
		ev["type"] = "com.warehouse.wms.workforce-scheduling.associate.QualificationExpired"
	}))
	if h.copy.saves != 0 || len(h.reader.committed) != 2 || len(h.dlq.written) != 0 || len(h.observer.outcomes) != 0 {
		t.Fatalf("saves %d, committed %d, dead-lettered %d, outcomes %v; want 0, 2, 0, none", h.copy.saves, len(h.reader.committed), len(h.dlq.written), h.observer.outcomes)
	}
}

// The producer's own work-rule policy examples, on the shared topic: committed
// past, nothing saved, nothing dead-lettered, no outcome counted.
func TestQualificationConsumer_IgnoresTheWorkRulePolicyEvent(t *testing.T) {
	s := loadPinnedScheduling(t)
	examples := s.Components.Messages["WorkRulePolicyChanged"].Examples
	if len(examples) == 0 {
		t.Fatal("the pinned spec carries no WorkRulePolicyChanged example")
	}
	h := newQualificationHarness(t)
	for _, ex := range examples {
		h.handle(t, s.example(t, "WorkRulePolicyChanged", ex.Name))
	}
	if h.copy.saves != 0 || len(h.reader.committed) != len(examples) || len(h.dlq.written) != 0 || len(h.observer.outcomes) != 0 {
		t.Fatalf("saves %d, committed %d of %d, dead-lettered %d, outcomes %v; want 0, all, 0, none", h.copy.saves, len(h.reader.committed), len(examples), len(h.dlq.written), h.observer.outcomes)
	}
}

// The producer's own time off example, on the shared topic: committed past,
// nothing saved, nothing dead-lettered, no outcome counted.
func TestQualificationConsumer_IgnoresTheTimeOffEvent(t *testing.T) {
	s := loadPinnedScheduling(t)
	examples := s.Components.Messages["TimeOffApproved"].Examples
	if len(examples) == 0 {
		t.Fatal("the pinned spec carries no TimeOffApproved example")
	}
	h := newQualificationHarness(t)
	for _, ex := range examples {
		h.handle(t, s.example(t, "TimeOffApproved", ex.Name))
	}
	if h.copy.saves != 0 || len(h.reader.committed) != len(examples) || len(h.dlq.written) != 0 || len(h.observer.outcomes) != 0 {
		t.Fatalf("saves %d, committed %d of %d, dead-lettered %d, outcomes %v; want 0, all, 0, none", h.copy.saves, len(h.reader.committed), len(examples), len(h.dlq.written), h.observer.outcomes)
	}
}

// The producer's own roster examples (a publication, an assignment, a late
// assignment, a removal) and its coverage gaps, on the shared topic: committed past, nothing saved,
// nothing dead-lettered, no outcome counted.
func TestQualificationConsumer_IgnoresTheRosterEvents(t *testing.T) {
	s := loadPinnedScheduling(t)
	h := newQualificationHarness(t)
	n := 0
	for _, msg := range []string{"SchedulePublished", "AssociateScheduled", "AssociateUnscheduled", "CoverageGapDetected"} {
		examples := s.Components.Messages[msg].Examples
		if len(examples) == 0 {
			t.Fatalf("the pinned spec carries no %s example", msg)
		}
		for _, ex := range examples {
			n++
			h.handle(t, s.example(t, msg, ex.Name))
		}
	}
	if h.copy.saves != 0 || len(h.reader.committed) != n || len(h.dlq.written) != 0 || len(h.observer.outcomes) != 0 {
		t.Fatalf("saves %d, committed %d of %d, dead-lettered %d, outcomes %v; want 0, all, 0, none", h.copy.saves, len(h.reader.committed), n, len(h.dlq.written), h.observer.outcomes)
	}
}

// Redelivery after the offset was lost: the claim makes it a no-op.
func TestQualificationConsumer_RedeliveryIsANoOp(t *testing.T) {
	g, _, _, _ := qualificationGoldens(t)
	h := newQualificationHarness(t)
	for range 2 {
		h.handle(t, g)
	}
	if h.copy.saves != 1 || len(h.reader.committed) != 2 {
		t.Fatalf("saves %d, committed %d; want the redelivery claimed once and both offsets committed", h.copy.saves, len(h.reader.committed))
	}
	if want := []string{usecases.OutcomeApplied, usecases.OutcomeDuplicate}; !slices.Equal(h.observer.outcomes, want) {
		t.Fatalf("outcomes %v, want %v", h.observer.outcomes, want)
	}
}

// Only a message that changed the copy stamps the last-applied gauge.
func TestQualificationConsumer_OnlyAChangeStampsTheLastAppliedInstant(t *testing.T) {
	g, _, renewed, revoked := qualificationGoldens(t)
	h := newQualificationHarness(t)
	h.handle(t, renewed) // applied
	h.handle(t, g)       // stale
	h.handle(t, renewed) // duplicate
	if len(h.observer.applied) != 1 {
		t.Fatalf("stamped %d times after one change, a stale and a duplicate", len(h.observer.applied))
	}
	h.handle(t, revoked) // tombstoned: the copy changed
	if len(h.observer.applied) != 2 || h.observer.applied[0] != applyInstant {
		t.Fatalf("stamps %v, want two at %s", h.observer.applied, applyInstant)
	}
}

// A malformed message is dead-lettered (raw, with error headers), counted as
// poison and committed past; nothing reaches the copy and the loop goes on.
func TestQualificationConsumer_DeadLettersPoisonMessages(t *testing.T) {
	g, _, _, rev := qualificationGoldens(t)
	cases := map[string][]byte{
		"not json":                 []byte("{not json"),
		"retired flat envelope":    []byte(`{"event_id":"x","event_type":"QualificationGranted","payload":{}}`),
		"grant without associate":  edited(t, g, func(_, d map[string]any) { delete(d, "associate_id") }),
		"grant without name":       edited(t, g, func(_, d map[string]any) { d["qualification"] = "" }),
		"grant without a version":  edited(t, g, func(_, d map[string]any) { delete(d, "version") }),
		"grant at version 0":       edited(t, g, func(_, d map[string]any) { d["version"] = 0 }),
		"grant without first day":  edited(t, g, func(_, d map[string]any) { delete(d, "valid_from") }),
		"grant with a bad day":     edited(t, g, func(_, d map[string]any) { d["valid_from"] = "2026-02-30" }),
		"grant with a bad end":     edited(t, g, func(_, d map[string]any) { d["valid_until"] = "next year" }),
		"window ends before start": edited(t, g, func(_, d map[string]any) { d["valid_until"] = "2026-11-30" }),
		"undecodable data":         edited(t, g, func(_, d map[string]any) { d["version"] = "two" }),
		"revoke without name":      edited(t, rev, func(_, d map[string]any) { delete(d, "qualification") }),
		"revoke at version 0":      edited(t, rev, func(_, d map[string]any) { d["version"] = 0 }),

		// The shapes of a name and of an associate id: 1-64 bytes of text, no
		// control character, nothing that decodes to U+FFFD. Each is parked at once.
		"name of 65 bytes":                edited(t, g, func(_, d map[string]any) { d["qualification"] = strings.Repeat("n", 65) }),
		"name of 100000 bytes":            edited(t, g, func(_, d map[string]any) { d["qualification"] = strings.Repeat("n", 100000) }),
		"name with a TAB":                 edited(t, g, func(_, d map[string]any) { d["qualification"] = "fork\tlift" }),
		"name with a NUL":                 edited(t, g, func(_, d map[string]any) { d["qualification"] = "fork\x00lift" }),
		"name with a C1 control":          edited(t, g, func(_, d map[string]any) { d["qualification"] = "fork\u0085lift" }),
		"name with U+FFFD":                edited(t, g, func(_, d map[string]any) { d["qualification"] = "fork\ufffdlift" }),
		"name with a lone surrogate":      rawName(t, g, `fork\ud800lift`),
		"name with an invalid UTF-8 byte": rawName(t, g, "fork\xfflift"),
		"associate of 65 bytes":           withAssociate(t, g, strings.Repeat("a", 65)),
		"associate with a control":        withAssociate(t, g, "EMP\x071042"),
		"associate with U+FFFD":           withAssociate(t, g, "EMP\ufffd1042"),
		"revoked name with a TAB":         edited(t, rev, func(_, d map[string]any) { d["qualification"] = "fork\tlift" }),
		"revoked associate of 65 bytes":   withAssociate(t, rev, strings.Repeat("a", 65)),
		"version above the column":        edited(t, g, func(_, d map[string]any) { d["version"] = 1 << 31 }),

		// The envelope's own claims: the v1 dataschema of this type, and a subject
		// equal to the associate id (the producer's ordering key).
		"dataschema v2": edited(t, g, func(ev, _ map[string]any) {
			ev["dataschema"] = "urn:warehouse:workforce-scheduling:events:QualificationGranted:v2"
		}),
		"foreign dataschema": edited(t, g, func(ev, _ map[string]any) {
			ev["dataschema"] = "urn:warehouse:somebody-else:events:QualificationGranted:v1"
		}),
		"other stream dataschema": edited(t, g, func(ev, _ map[string]any) {
			ev["dataschema"] = "urn:warehouse:workforce-scheduling:analytics:QualificationGranted:v1"
		}),
		"the other event's dataschema": edited(t, g, func(ev, _ map[string]any) {
			ev["dataschema"] = "urn:warehouse:workforce-scheduling:events:QualificationRevoked:v1"
		}),
		"revoked with granted's schema": edited(t, rev, func(ev, _ map[string]any) {
			ev["dataschema"] = "urn:warehouse:workforce-scheduling:events:QualificationGranted:v1"
		}),
		"no dataschema":                edited(t, g, func(ev, _ map[string]any) { delete(ev, "dataschema") }),
		"subject is another associate": edited(t, g, func(ev, _ map[string]any) { ev["subject"] = "EMP-9999" }),
		"revoked subject differs":      edited(t, rev, func(ev, _ map[string]any) { ev["subject"] = "EMP-9999" }),
		"no subject":                   edited(t, g, func(ev, _ map[string]any) { delete(ev, "subject") }),
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			h := newQualificationHarness(t)
			h.handle(t, raw)
			if h.copy.saves != 0 || len(h.dlq.written) != 1 || len(h.reader.committed) != 1 {
				t.Fatalf("saves %d, dead-lettered %d, committed %d; want 0, 1, 1", h.copy.saves, len(h.dlq.written), len(h.reader.committed))
			}
			dl := h.dlq.written[0]
			if string(dl.Value) != string(raw) || dl.Topic != "" || string(dl.Key) != "EMP-1042" {
				t.Fatal("the dead letter must carry the raw value and key and leave the topic to the writer")
			}
			headers := map[string]string{}
			for _, hd := range dl.Headers {
				headers[hd.Key] = string(hd.Value)
			}
			if headers["x-dlq-source-topic"] != QualificationTopic || headers["x-dlq-error"] == "" || headers["x-dlq-failed-at"] != applyInstant.Format(time.RFC3339) {
				t.Fatalf("dead-letter headers %v", headers)
			}
			if !slices.Equal(h.observer.outcomes, []string{usecases.OutcomePoison}) {
				t.Fatalf("outcomes %v, want [poison]", h.observer.outcomes)
			}
		})
	}
}

// A poison message never blocks the partition: the next message is applied.
func TestQualificationConsumer_PoisonDoesNotBlockTheNextMessage(t *testing.T) {
	g, _, _, _ := qualificationGoldens(t)
	h := newQualificationHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.reader.cancel = cancel
	h.reader.queue = []segmentio.Message{qualificationMessageOf([]byte("{not json")), qualificationMessageOf(g)}
	if err := h.consumer.Run(ctx); err != nil {
		t.Fatalf("Run = %v, want a clean stop", err)
	}
	if _, ok := h.copy.rows[key("forklift")]; !ok || len(h.reader.committed) != 2 || len(h.dlq.written) != 1 {
		t.Fatalf("copy %v, committed %d, dead-lettered %d; want the grant applied after the poison", h.copy.rows, len(h.reader.committed), len(h.dlq.written))
	}
}

// A database blip never loses a fact: the apply keeps failing with a
// connection error for ten attempts and in all that time nothing is
// dead-lettered and the offset is not committed; when the database is back the
// message is applied exactly once and only then committed.
func TestQualificationConsumer_ADatabaseBlipIsRetriedNeverDeadLettered(t *testing.T) {
	_, _, _, revoked := qualificationGoldens(t)
	h := newQualificationHarness(t)
	h.copy.saveErr, h.copy.failFirst = errors.New("write tcp 10.0.0.1:5432: connection reset by peer"), 10
	h.copy.beforeSave = func(n int) {
		if len(h.dlq.written) != 0 || len(h.reader.committed) != 0 {
			t.Errorf("before attempt %d: dead-lettered %d, committed %d; want neither while the database is down", n, len(h.dlq.written), len(h.reader.committed))
		}
	}
	if err := h.handleWithin(t, revoked); err != nil {
		t.Fatalf("handleFetched = %v, want the message applied once the database is back", err)
	}
	if h.copy.saves != 11 || len(h.dlq.written) != 0 || len(h.reader.committed) != 1 {
		t.Fatalf("saves %d, dead-lettered %d, committed %d; want 11, 0, 1", h.copy.saves, len(h.dlq.written), len(h.reader.committed))
	}
	if got := h.copy.rows[key("Pick-Ünï")]; !got.Revoked || got.Version != 5 {
		t.Fatalf("the revocation was lost: copy holds %+v", got)
	}
	want := append(slices.Repeat([]string{usecases.OutcomeRetried}, 10), usecases.OutcomeTombstoned)
	if !slices.Equal(h.observer.outcomes, want) {
		t.Fatalf("outcomes %v, want ten retries and the revocation tombstoned", h.observer.outcomes)
	}
}

// The wait between attempts is capped, so a long outage does not stretch the
// recovery of a message without bound.
func TestQualificationConsumer_TheRetryWaitGrowsToItsCap(t *testing.T) {
	g, _, _, _ := qualificationGoldens(t)
	h := newQualificationHarness(t)
	var lines strings.Builder
	h.consumer.logger = slog.New(slog.NewTextHandler(&lines, nil))
	h.consumer.retryInitial, h.consumer.retryMax = 4*time.Millisecond, 8*time.Millisecond
	h.copy.saveErr, h.copy.failFirst = errors.New("timeout"), 8
	if err := h.handleWithin(t, g); err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(lines.String(), "applying the message failed, retrying"); n != 8 {
		t.Fatalf("logged %d retries, want 8:\n%s", n, lines.String())
	}
	for _, l := range strings.Split(lines.String(), "\n") {
		if m := regexp.MustCompile(`retry_in=(\S+)`).FindStringSubmatch(l); m != nil {
			if d, err := time.ParseDuration(m[1]); err != nil || d > 12*time.Millisecond { // the cap plus the jitter
				t.Errorf("waited %s before a retry, want at most the 8ms cap plus jitter", m[1])
			}
		}
	}
}

// What the data itself caused, said by the store, is parked at once, never retried.
func TestQualificationConsumer_AStoreRefusalIsDeadLetteredAtOnce(t *testing.T) {
	g, _, _, _ := qualificationGoldens(t)
	h := newQualificationHarness(t)
	h.copy.saveErr = fmt.Errorf("%w: new row violates check constraint", ports.ErrStoreRejected)
	if err := h.handleWithin(t, g); err != nil {
		t.Fatalf("handleFetched = %v, want the message parked", err)
	}
	if h.copy.saves != 1 || len(h.dlq.written) != 1 || len(h.reader.committed) != 1 {
		t.Fatalf("saves %d, dead-lettered %d, committed %d; want 1, 1, 1", h.copy.saves, len(h.dlq.written), len(h.reader.committed))
	}
	if !slices.Equal(h.observer.outcomes, []string{usecases.OutcomePoison}) {
		t.Fatalf("outcomes %v, want [poison]", h.observer.outcomes)
	}
}

// A record that breaks the contract is never retried: the use case refuses it
// before claiming anything, and the consumer gives up on the first answer.
func TestQualificationConsumer_AnInvalidRecordIsNotRetried(t *testing.T) {
	h := newQualificationHarness(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	bad := qualificationMessage{id: "evt-bad", rec: qualification.Record{Key: key("pick"), ValidFrom: "2026-12-01", Version: 0}, relevant: true}
	if _, err := h.consumer.recordWithRetry(ctx, bad); !errors.Is(err, qualification.ErrInvalidRecord) {
		t.Fatalf("recordWithRetry = %v, want ErrInvalidRecord (not the deadline)", err)
	}
	if h.copy.saves != 0 || len(h.observer.outcomes) != 0 {
		t.Fatalf("saves %d, outcomes %v; want it refused at once, no retry counted", h.copy.saves, h.observer.outcomes)
	}
}

// Stopping the consumer in the middle of a long outage ends the retries without
// a dead letter and without a commit: the message is redelivered on the next start.
func TestQualificationConsumer_AStopDuringAnOutageEndsTheRetries(t *testing.T) {
	g, _, _, _ := qualificationGoldens(t)
	h := newQualificationHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.copy.saveErr = errors.New("connection refused")
	h.copy.beforeSave = func(n int) {
		if n == 3 {
			cancel()
		}
	}
	err := h.consumer.handleFetched(ctx, qualificationMessageOf(g))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("handleFetched = %v, want context.Canceled", err)
	}
	if len(h.dlq.written) != 0 || len(h.reader.committed) != 0 {
		t.Fatalf("dead-lettered %d, committed %d; want neither", len(h.dlq.written), len(h.reader.committed))
	}
	if h.copy.saves > 4 {
		t.Fatalf("saves %d: the retries went on after the stop", h.copy.saves)
	}
}

// A write the store's guard turned into a no-op (a lost race) is stale: counted
// as such and it does not stamp the last-applied gauge.
func TestQualificationConsumer_ALostRaceIsStaleAndStampsNothing(t *testing.T) {
	g, _, _, _ := qualificationGoldens(t)
	h := newQualificationHarness(t)
	h.copy.unchanged = true
	h.handle(t, g)
	if !slices.Equal(h.observer.outcomes, []string{usecases.OutcomeStale}) || len(h.observer.applied) != 0 {
		t.Fatalf("outcomes %v, stamps %d; want [stale] and no stamp", h.observer.outcomes, len(h.observer.applied))
	}
	if len(h.reader.committed) != 1 {
		t.Fatalf("committed %d, want the stale message committed past", len(h.reader.committed))
	}
}

// The consumer joins the group it was built with: the operator's value, not
// another consumer's.
func TestQualificationConsumer_JoinsTheGroupItWasBuiltWith(t *testing.T) {
	c := NewQualificationConsumer([]string{"localhost:9092"}, QualificationTopic, "workforce-qualifications-itest", &usecases.RecordQualification{}, nil, nil)
	defer func() { _ = c.Close() }()
	if got := c.Group(); got != "workforce-qualifications-itest" {
		t.Fatalf("Group() = %q, want the group it was built with", got)
	}
}

// Cancellation mid-apply is a shutdown: no dead letter, no commit, no count.
func TestQualificationConsumer_CancelledApplyIsNeverDeadLettered(t *testing.T) {
	g, _, _, _ := qualificationGoldens(t)
	h := newQualificationHarness(t)
	h.copy.saveErr = errors.New("interrupted")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := h.consumer.handleFetched(ctx, qualificationMessageOf(g)); !errors.Is(err, context.Canceled) {
		t.Fatalf("handleFetched = %v, want context.Canceled", err)
	}
	if len(h.dlq.written) != 0 || len(h.reader.committed) != 0 || len(h.observer.outcomes) != 0 {
		t.Fatalf("dead-lettered %d, committed %d, outcomes %v; want none", len(h.dlq.written), len(h.reader.committed), h.observer.outcomes)
	}
}

func TestQualificationConsumer_RunStopsCleanlyAndSurfacesSinkFailures(t *testing.T) {
	g, _, _, _ := qualificationGoldens(t)
	h := newQualificationHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	h.reader.cancel = cancel
	h.reader.queue = []segmentio.Message{qualificationMessageOf(g)}
	if err := h.consumer.Run(ctx); err != nil {
		t.Fatalf("Run = %v, want a clean stop", err)
	}
	if len(h.reader.committed) != 1 {
		t.Fatalf("committed %d, want 1", len(h.reader.committed))
	}

	h = newQualificationHarness(t)
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	h.reader.cancel = cancel
	h.dlq.err = errors.New("broker down")
	h.reader.queue = []segmentio.Message{qualificationMessageOf([]byte("{not json"))}
	if err := h.consumer.Run(ctx); err == nil {
		t.Fatal("a failed dead-letter write must stop Run")
	}
	if len(h.observer.outcomes) != 0 || len(h.reader.committed) != 0 {
		t.Fatalf("a poison message whose dead letter failed was counted %v or committed %d", h.observer.outcomes, len(h.reader.committed))
	}
	if err := h.consumer.Close(); err != nil {
		t.Fatal(err)
	}
}

// A consumer without an observer still applies and dead-letters.
func TestQualificationConsumer_WorksWithoutAnObserver(t *testing.T) {
	g, _, _, _ := qualificationGoldens(t)
	h := newQualificationHarness(t)
	h.consumer.observer = nil
	h.handle(t, g)
	h.handle(t, []byte("{not json"))
	if len(h.copy.rows) != 1 || len(h.dlq.written) != 1 {
		t.Fatalf("rows %d, dead-lettered %d; want 1 and 1", len(h.copy.rows), len(h.dlq.written))
	}
}

// The dead letters go to <topic>.dlq on the same brokers, written by the
// consumer's own writer.
func TestQualificationConsumer_DeadLettersToTheTopicsDlq(t *testing.T) {
	c := NewQualificationConsumer([]string{"localhost:9092"}, QualificationTopic, "g", &usecases.RecordQualification{}, nil, nil)
	defer func() { _ = c.Close() }()
	w, ok := c.dlq.(*segmentio.Writer)
	if !ok {
		t.Fatalf("the dead-letter sink is a %T, want the kafka writer", c.dlq)
	}
	if w.Topic != "warehouse.workforce-scheduling.events.dlq" {
		t.Fatalf("dead letters go to %q, want warehouse.workforce-scheduling.events.dlq", w.Topic)
	}
}
