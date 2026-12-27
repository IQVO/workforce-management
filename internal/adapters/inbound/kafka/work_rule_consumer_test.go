package kafka

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	segmentio "github.com/segmentio/kafka-go"

	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/application/usecases"
	"github.com/claudioed/workforce-management/internal/domain/shared"
	"github.com/claudioed/workforce-management/internal/domain/workrule"
)

// fakeWorkRuleCopy is a ports.WorkRulePolicyCopy over a map that applies the
// store's own version guard, like the Postgres upsert does.
type fakeWorkRuleCopy struct {
	rows    map[shared.SiteCode]workrule.Policy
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

func (f *fakeWorkRuleCopy) Find(_ context.Context, site shared.SiteCode) (workrule.Policy, bool, error) {
	p, ok := f.rows[site]
	return p, ok, nil
}

func (f *fakeWorkRuleCopy) Save(_ context.Context, p workrule.Policy) (bool, error) {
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
	if stored, ok := f.rows[p.Site]; ok && !p.Supersedes(stored, ok) {
		return false, nil
	}
	f.rows[p.Site] = p
	return true, nil
}

// recordingWorkRuleObserver remembers what the consumer reported.
type recordingWorkRuleObserver struct {
	outcomes []string
	applied  []time.Time
}

func (o *recordingWorkRuleObserver) CapSource(context.Context, string) {}
func (o *recordingWorkRuleObserver) MessageHandled(_ context.Context, outcome string) {
	o.outcomes = append(o.outcomes, outcome)
}
func (o *recordingWorkRuleObserver) Applied(_ context.Context, at time.Time) {
	o.applied = append(o.applied, at)
}

type workRuleHarness struct {
	consumer *WorkRuleConsumer
	reader   *fakeReader
	dlq      *fakeDLQ
	copy     *fakeWorkRuleCopy
	observer *recordingWorkRuleObserver
}

func newWorkRuleHarness(t *testing.T) *workRuleHarness {
	t.Helper()
	return newWorkRuleHarnessLogging(t, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func newWorkRuleHarnessLogging(t *testing.T, logger *slog.Logger) *workRuleHarness {
	t.Helper()
	h := &workRuleHarness{reader: &fakeReader{}, dlq: &fakeDLQ{}, copy: &fakeWorkRuleCopy{rows: map[shared.SiteCode]workrule.Policy{}}, observer: &recordingWorkRuleObserver{}}
	claims := &fakeClaims{seen: map[string]bool{}}
	record := &usecases.RecordWorkRulePolicy{Policies: h.copy, Processed: claims, UnitOfWork: fakeUnitOfWork{claims: claims}}
	h.consumer = newWorkRuleConsumer(h.reader, h.dlq, record, h.observer, logger)
	h.consumer.now = func() time.Time { return applyInstant }
	h.consumer.retryInitial, h.consumer.retryMax = time.Millisecond, 2*time.Millisecond
	return h
}

// handleWithin is handle under a deadline, so a consumer that retries a message
// it should have parked (or parks one it should have retried) fails by name
// instead of hanging the package.
func (h *workRuleHarness) handleWithin(t *testing.T, raw []byte) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return h.consumer.handleFetched(ctx, workRuleMessageOf(raw))
}

func (h *workRuleHarness) handle(t *testing.T, raw []byte) {
	t.Helper()
	if err := h.consumer.handleFetched(context.Background(), workRuleMessageOf(raw)); err != nil {
		t.Fatal(err)
	}
}

func workRuleMessageOf(value []byte) segmentio.Message {
	return segmentio.Message{Topic: WorkRuleTopic, Key: []byte("WH1"), Value: value}
}

// workRuleGoldens are the producer's own examples (defined: 600 minutes at
// version 1; changed: 480 minutes at version 2), never hand-written.
func workRuleGoldens(t *testing.T) (defined, changed []byte) {
	t.Helper()
	s := loadPinnedScheduling(t)
	return s.example(t, "WorkRulePolicyChanged", "defined"), s.example(t, "WorkRulePolicyChanged", "changed")
}

func withSite(t *testing.T, raw []byte, site string) []byte {
	t.Helper()
	return edited(t, raw, func(ev, d map[string]any) { ev["subject"] = site; d["site"] = site })
}

func policyAt(site string, minutes, version int) workrule.Policy {
	return workrule.Policy{Site: shared.SiteCode(site), MaxShiftMinutes: minutes, Version: version}
}

// Each golden message lands in the copy with the value the cap reads.
func TestWorkRuleConsumer_AppliesEachGoldenMessage(t *testing.T) {
	defined, changed := workRuleGoldens(t)
	for label, c := range map[string]struct {
		raw  []byte
		want workrule.Policy
	}{
		"defined": {defined, policyAt("WH1", 600, 1)},
		"changed": {changed, policyAt("WH1", 480, 2)},
	} {
		t.Run(label, func(t *testing.T) {
			h := newWorkRuleHarness(t)
			h.handle(t, c.raw)
			if got := h.copy.rows["WH1"]; got != c.want {
				t.Fatalf("copy = %+v, want %+v", got, c.want)
			}
			if len(h.reader.committed) != 1 || len(h.dlq.written) != 0 {
				t.Fatalf("committed %d, dead-lettered %d; want 1 and 0", len(h.reader.committed), len(h.dlq.written))
			}
		})
	}
}

// The producer states the limits of every value the cap reads: a value on the
// edge of the range is applied, never parked.
func TestWorkRuleConsumer_AppliesTheEdgesOfTheRange(t *testing.T) {
	defined, _ := workRuleGoldens(t)
	for _, minutes := range []int{workrule.MinShiftMinutes, workrule.MaxShiftMinutes} {
		h := newWorkRuleHarness(t)
		h.handle(t, edited(t, defined, func(_, d map[string]any) { d["max_shift_minutes"] = minutes }))
		if got := h.copy.rows["WH1"].MaxShiftMinutes; got != minutes || len(h.dlq.written) != 0 {
			t.Fatalf("%d minutes: copy holds %d, dead-lettered %d", minutes, got, len(h.dlq.written))
		}
	}
}

// The highest version wins whatever the delivery order; an equal or lower
// version is a no-op.
func TestWorkRuleConsumer_KeepsTheHighestVersion(t *testing.T) {
	defined, changed := workRuleGoldens(t)
	h := newWorkRuleHarness(t)
	h.handle(t, changed)                                                                                                                // v2 first
	h.handle(t, defined)                                                                                                                // v1 late: stale
	h.handle(t, edited(t, defined, func(ev, d map[string]any) { ev["id"] = "late-equal"; d["version"] = 2 }))                           // equal: stale
	h.handle(t, edited(t, defined, func(ev, d map[string]any) { ev["id"] = "higher"; d["version"] = 6; d["max_shift_minutes"] = 720 })) // higher: applied
	if got := h.copy.rows["WH1"]; got != policyAt("WH1", 720, 6) {
		t.Fatalf("copy = %+v, want 720 minutes at version 6", got)
	}
	want := []string{usecases.OutcomeApplied, usecases.OutcomeStale, usecases.OutcomeStale, usecases.OutcomeApplied}
	if !slices.Equal(h.observer.outcomes, want) {
		t.Fatalf("outcomes %v, want %v", h.observer.outcomes, want)
	}
}

// Sites are independent facts, compared byte for byte.
func TestWorkRuleConsumer_SitesAreNeverFolded(t *testing.T) {
	defined, _ := workRuleGoldens(t)
	h := newWorkRuleHarness(t)
	for i, site := range []string{"WH1", "wh1", "Wh1", " WH1", "WH1 ", "Ünï-1"} {
		raw := withSite(t, defined, site)
		h.handle(t, edited(t, raw, func(ev, _ map[string]any) { ev["id"] = fmt.Sprintf("id-%d", i) }))
	}
	if len(h.copy.rows) != 6 {
		t.Fatalf("the copy holds %d rows, want 6 distinct sites", len(h.copy.rows))
	}
}

// Redelivery after the offset was lost: the claim on the CloudEvents id makes it
// a no-op, even when the same id carries a higher version.
func TestWorkRuleConsumer_RedeliveryIsANoOp(t *testing.T) {
	defined, _ := workRuleGoldens(t)
	h := newWorkRuleHarness(t)
	h.handle(t, defined)
	h.handle(t, defined)
	h.handle(t, edited(t, defined, func(_, d map[string]any) { d["version"] = 9; d["max_shift_minutes"] = 960 }))
	if h.copy.saves != 1 || len(h.reader.committed) != 3 {
		t.Fatalf("saves %d, committed %d; want the id claimed once and every offset committed", h.copy.saves, len(h.reader.committed))
	}
	want := []string{usecases.OutcomeApplied, usecases.OutcomeDuplicate, usecases.OutcomeDuplicate}
	if !slices.Equal(h.observer.outcomes, want) {
		t.Fatalf("outcomes %v, want %v", h.observer.outcomes, want)
	}
	if got := h.copy.rows["WH1"]; got != policyAt("WH1", 600, 1) {
		t.Fatalf("copy = %+v: a redelivered id changed the copy", got)
	}
}

// Every other message of the topic is committed past: nothing saved, nothing
// dead-lettered, nothing counted. The whole channel is walked, so a message the
// producer adds is exercised here too.
func TestWorkRuleConsumer_CommitsPastEveryOtherMessageOfTheTopic(t *testing.T) {
	s := loadPinnedScheduling(t)
	h := newWorkRuleHarness(t)
	n := 0
	for name := range s.Channels["workforceSchedulingEvents"].Messages {
		if name == "WorkRulePolicyChanged" {
			continue
		}
		for _, ex := range s.Components.Messages[name].Examples {
			n++
			h.handle(t, s.example(t, name, ex.Name))
		}
	}
	if n < 10 {
		t.Fatalf("walked %d examples of the other messages: the pinned channel looks empty", n)
	}
	if h.copy.saves != 0 || len(h.reader.committed) != n || len(h.dlq.written) != 0 || len(h.observer.outcomes) != 0 {
		t.Fatalf("saves %d, committed %d of %d, dead-lettered %d, outcomes %v; want 0, all, 0, none", h.copy.saves, len(h.reader.committed), n, len(h.dlq.written), h.observer.outcomes)
	}
}

// An unknown type, even one that names a work-rule policy, is not ours.
func TestWorkRuleConsumer_IgnoresAnUnknownType(t *testing.T) {
	defined, _ := workRuleGoldens(t)
	h := newWorkRuleHarness(t)
	for _, typ := range []string{
		"com.warehouse.wms.workforce-scheduling.workrulepolicy.WorkRulePolicyRetired",
		"com.warehouse.wms.workforce-scheduling.workrulepolicy.WorkRulePolicyChanged.v2",
		"com.warehouse.wms.workforce-scheduling.work-rule-policy.WorkRulePolicyChanged",
		"com.warehouse.wes.somebody-else.workrulepolicy.WorkRulePolicyChanged",
	} {
		h.handle(t, edited(t, defined, func(ev, _ map[string]any) { ev["type"] = typ }))
	}
	if h.copy.saves != 0 || len(h.reader.committed) != 4 || len(h.dlq.written) != 0 || len(h.observer.outcomes) != 0 {
		t.Fatalf("saves %d, committed %d, dead-lettered %d, outcomes %v; want 0, 4, 0, none", h.copy.saves, len(h.reader.committed), len(h.dlq.written), h.observer.outcomes)
	}
}

// Only a message that changed the copy stamps the last-applied gauge.
func TestWorkRuleConsumer_OnlyAChangeStampsTheLastAppliedInstant(t *testing.T) {
	defined, changed := workRuleGoldens(t)
	h := newWorkRuleHarness(t)
	h.handle(t, changed) // applied
	h.handle(t, defined) // stale
	h.handle(t, changed) // duplicate
	if len(h.observer.applied) != 1 || h.observer.applied[0] != applyInstant {
		t.Fatalf("stamps %v, want one at %s", h.observer.applied, applyInstant)
	}
}

// A malformed message is dead-lettered (raw, with error headers), counted as
// poison and committed past; nothing reaches the copy.
func TestWorkRuleConsumer_DeadLettersPoisonMessages(t *testing.T) {
	g, _ := workRuleGoldens(t)
	setData := func(key string, v any) []byte { return edited(t, g, func(_, d map[string]any) { d[key] = v }) }
	setEnv := func(key string, v any) []byte { return edited(t, g, func(ev, _ map[string]any) { ev[key] = v }) }
	cases := map[string][]byte{
		"not json":              []byte("{not json"),
		"retired flat envelope": []byte(`{"event_id":"x","event_type":"WorkRulePolicyChanged","payload":{}}`),
		"no site":               edited(t, g, func(_, d map[string]any) { delete(d, "site") }),
		"empty site":            withSite(t, g, ""),
		"no max_shift_minutes":  edited(t, g, func(_, d map[string]any) { delete(d, "max_shift_minutes") }),
		"no version":            edited(t, g, func(_, d map[string]any) { delete(d, "version") }),
		"undecodable minutes":   setData("max_shift_minutes", "ten hours"),
		"fractional minutes":    setData("max_shift_minutes", 600.5),
		"undecodable version":   setData("version", "two"),

		// The producer validates 60..960: anything outside is not a policy the
		// owner could have published, and is never applied.
		"minutes 0":                setData("max_shift_minutes", 0),
		"minutes 59":               setData("max_shift_minutes", 59),
		"minutes 961":              setData("max_shift_minutes", 961),
		"minutes negative":         setData("max_shift_minutes", -480),
		"minutes a whole day":      setData("max_shift_minutes", 1440),
		"minutes beyond an int":    setData("max_shift_minutes", 1e30),
		"version 0":                setData("version", 0),
		"version negative":         setData("version", -1),
		"version above the column": setData("version", 1<<31),

		// The shape of a site: 1-64 bytes of text, no control character, nothing
		// that decodes to U+FFFD.
		"site of 65 bytes":           withSite(t, g, strings.Repeat("s", 65)),
		"site of 100000 bytes":       withSite(t, g, strings.Repeat("s", 100000)),
		"site with a TAB":            withSite(t, g, "WH\t1"),
		"site with a NUL":            withSite(t, g, "WH\x001"),
		"site with a C1 control":     withSite(t, g, "WH\u00851"),
		"site with U+FFFD":           withSite(t, g, "WH\ufffd1"),
		"site with a lone surrogate": bytesReplace(t, g, "WH1", `WH\ud8001`),
		"site with an invalid byte":  bytesReplace(t, g, "WH1", "WH\xff1"),

		// The envelope's own claims: the v1 dataschema of this type, and a subject
		// equal to the site (the producer's ordering key).
		"dataschema v2":              setEnv("dataschema", "urn:warehouse:workforce-scheduling:events:WorkRulePolicyChanged:v2"),
		"foreign dataschema":         setEnv("dataschema", "urn:warehouse:somebody-else:events:WorkRulePolicyChanged:v1"),
		"other stream dataschema":    setEnv("dataschema", "urn:warehouse:workforce-scheduling:analytics:WorkRulePolicyChanged:v1"),
		"another event's dataschema": setEnv("dataschema", "urn:warehouse:workforce-scheduling:events:QualificationGranted:v1"),
		"no dataschema":              edited(t, g, func(ev, _ map[string]any) { delete(ev, "dataschema") }),
		"subject is another site":    setEnv("subject", "WH2"),
		"subject differs by case":    setEnv("subject", "wh1"),
		"no subject":                 edited(t, g, func(ev, _ map[string]any) { delete(ev, "subject") }),
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			h := newWorkRuleHarness(t)
			h.handle(t, raw)
			if h.copy.saves != 0 || len(h.dlq.written) != 1 || len(h.reader.committed) != 1 {
				t.Fatalf("saves %d, dead-lettered %d, committed %d; want 0, 1, 1", h.copy.saves, len(h.dlq.written), len(h.reader.committed))
			}
			dl := h.dlq.written[0]
			if string(dl.Value) != string(raw) || dl.Topic != "" || string(dl.Key) != "WH1" {
				t.Fatal("the dead letter must carry the raw value and key and leave the topic to the writer")
			}
			headers := map[string]string{}
			for _, hd := range dl.Headers {
				headers[hd.Key] = string(hd.Value)
			}
			if headers["x-dlq-source-topic"] != WorkRuleTopic || headers["x-dlq-error"] == "" || headers["x-dlq-failed-at"] != applyInstant.Format(time.RFC3339) {
				t.Fatalf("dead-letter headers %v", headers)
			}
			if !slices.Equal(h.observer.outcomes, []string{usecases.OutcomePoison}) {
				t.Fatalf("outcomes %v, want [poison]", h.observer.outcomes)
			}
		})
	}
}

// bytesReplace splices raw bytes into the encoded message as text, since
// json.Marshal would turn them into U+FFFD.
func bytesReplace(t *testing.T, raw []byte, old, repl string) []byte {
	t.Helper()
	if !strings.Contains(string(raw), old) {
		t.Fatalf("the golden does not contain %q", old)
	}
	return []byte(strings.ReplaceAll(string(raw), `"`+old+`"`, `"`+repl+`"`))
}

// A poison message never blocks the partition: the next message is applied.
func TestWorkRuleConsumer_PoisonDoesNotBlockTheNextMessage(t *testing.T) {
	g, _ := workRuleGoldens(t)
	h := newWorkRuleHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.reader.cancel = cancel
	h.reader.queue = []segmentio.Message{workRuleMessageOf([]byte("{not json")), workRuleMessageOf(g)}
	if err := h.consumer.Run(ctx); err != nil {
		t.Fatalf("Run = %v, want a clean stop", err)
	}
	if _, ok := h.copy.rows["WH1"]; !ok || len(h.reader.committed) != 2 || len(h.dlq.written) != 1 {
		t.Fatalf("copy %v, committed %d, dead-lettered %d; want the policy applied after the poison", h.copy.rows, len(h.reader.committed), len(h.dlq.written))
	}
}

// A database blip never loses a fact: the apply keeps failing with a connection
// error for ten attempts and in all that time nothing is dead-lettered and the
// offset is not committed; when the database is back the message is applied
// exactly once and only then committed.
func TestWorkRuleConsumer_ADatabaseBlipIsRetriedNeverDeadLettered(t *testing.T) {
	g, _ := workRuleGoldens(t)
	h := newWorkRuleHarness(t)
	h.copy.saveErr, h.copy.failFirst = errors.New("write tcp 10.0.0.1:5432: connection reset by peer"), 10
	h.copy.beforeSave = func(n int) {
		if len(h.dlq.written) != 0 || len(h.reader.committed) != 0 {
			t.Errorf("before attempt %d: dead-lettered %d, committed %d; want neither while the database is down", n, len(h.dlq.written), len(h.reader.committed))
		}
	}
	if err := h.handleWithin(t, g); err != nil {
		t.Fatalf("handleFetched = %v, want the message applied once the database is back", err)
	}
	if h.copy.saves != 11 || len(h.dlq.written) != 0 || len(h.reader.committed) != 1 {
		t.Fatalf("saves %d, dead-lettered %d, committed %d; want 11, 0, 1", h.copy.saves, len(h.dlq.written), len(h.reader.committed))
	}
	want := append(slices.Repeat([]string{usecases.OutcomeRetried}, 10), usecases.OutcomeApplied)
	if !slices.Equal(h.observer.outcomes, want) || h.copy.rows["WH1"].Version != 1 {
		t.Fatalf("outcomes %v, copy %+v; want ten retries and the policy applied", h.observer.outcomes, h.copy.rows["WH1"])
	}
}

// The wait between attempts is capped.
func TestWorkRuleConsumer_TheRetryWaitGrowsToItsCap(t *testing.T) {
	g, _ := workRuleGoldens(t)
	var lines strings.Builder
	h := newWorkRuleHarnessLogging(t, slog.New(slog.NewTextHandler(&lines, nil)))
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
func TestWorkRuleConsumer_AStoreRefusalIsDeadLetteredAtOnce(t *testing.T) {
	g, _ := workRuleGoldens(t)
	h := newWorkRuleHarness(t)
	h.copy.saveErr = fmt.Errorf("%w: new row violates check constraint", ports.ErrStoreRejected)
	if err := h.handleWithin(t, g); err != nil {
		t.Fatalf("handleFetched = %v, want the message parked", err)
	}
	if h.copy.saves != 1 || len(h.dlq.written) != 1 || len(h.reader.committed) != 1 || !slices.Equal(h.observer.outcomes, []string{usecases.OutcomePoison}) {
		t.Fatalf("saves %d, dead-lettered %d, committed %d, outcomes %v; want 1, 1, 1, [poison]", h.copy.saves, len(h.dlq.written), len(h.reader.committed), h.observer.outcomes)
	}
}

// A policy that breaks the contract is never retried.
func TestWorkRuleConsumer_AnInvalidPolicyIsNotRetried(t *testing.T) {
	h := newWorkRuleHarness(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	bad := workRuleMessage{id: "evt-bad", policy: policyAt("WH1", 961, 1), relevant: true}
	if _, err := h.consumer.recordWithRetry(ctx, bad); !errors.Is(err, workrule.ErrInvalidPolicy) {
		t.Fatalf("recordWithRetry = %v, want ErrInvalidPolicy (not the deadline)", err)
	}
	if h.copy.saves != 0 || len(h.observer.outcomes) != 0 {
		t.Fatalf("saves %d, outcomes %v; want it refused at once, no retry counted", h.copy.saves, h.observer.outcomes)
	}
}

// Stopping the consumer in the middle of a long outage ends the retries without
// a dead letter and without a commit: the message is redelivered on the next start.
func TestWorkRuleConsumer_AStopDuringAnOutageEndsTheRetries(t *testing.T) {
	g, _ := workRuleGoldens(t)
	h := newWorkRuleHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.copy.saveErr = errors.New("connection refused")
	h.copy.beforeSave = func(n int) {
		if n == 3 {
			cancel()
		}
	}
	if err := h.consumer.handleFetched(ctx, workRuleMessageOf(g)); !errors.Is(err, context.Canceled) {
		t.Fatalf("handleFetched = %v, want context.Canceled", err)
	}
	if len(h.dlq.written) != 0 || len(h.reader.committed) != 0 || h.copy.saves > 4 {
		t.Fatalf("dead-lettered %d, committed %d, saves %d; want none, none, at most 4", len(h.dlq.written), len(h.reader.committed), h.copy.saves)
	}
}

// Cancellation mid-apply is a shutdown: no dead letter, no commit, no count.
func TestWorkRuleConsumer_CancelledApplyIsNeverDeadLettered(t *testing.T) {
	g, _ := workRuleGoldens(t)
	h := newWorkRuleHarness(t)
	h.copy.saveErr = errors.New("interrupted")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := h.consumer.handleFetched(ctx, workRuleMessageOf(g)); !errors.Is(err, context.Canceled) {
		t.Fatalf("handleFetched = %v, want context.Canceled", err)
	}
	if len(h.dlq.written) != 0 || len(h.reader.committed) != 0 || len(h.observer.outcomes) != 0 {
		t.Fatalf("dead-lettered %d, committed %d, outcomes %v; want none", len(h.dlq.written), len(h.reader.committed), h.observer.outcomes)
	}
}

// A write the store's guard turned into a no-op (a lost race) is stale: counted
// as such and it does not stamp the last-applied gauge.
func TestWorkRuleConsumer_ALostRaceIsStaleAndStampsNothing(t *testing.T) {
	g, _ := workRuleGoldens(t)
	h := newWorkRuleHarness(t)
	h.copy.unchanged = true
	h.handle(t, g)
	if !slices.Equal(h.observer.outcomes, []string{usecases.OutcomeStale}) || len(h.observer.applied) != 0 || len(h.reader.committed) != 1 {
		t.Fatalf("outcomes %v, stamps %d, committed %d; want [stale], no stamp, committed", h.observer.outcomes, len(h.observer.applied), len(h.reader.committed))
	}
}

func TestWorkRuleConsumer_RunStopsCleanlyAndSurfacesSinkFailures(t *testing.T) {
	g, _ := workRuleGoldens(t)
	h := newWorkRuleHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	h.reader.cancel = cancel
	h.reader.queue = []segmentio.Message{workRuleMessageOf(g)}
	if err := h.consumer.Run(ctx); err != nil || len(h.reader.committed) != 1 {
		t.Fatalf("Run = %v, committed %d; want a clean stop and 1", err, len(h.reader.committed))
	}

	h = newWorkRuleHarness(t)
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	h.reader.cancel = cancel
	h.dlq.err = errors.New("broker down")
	h.reader.queue = []segmentio.Message{workRuleMessageOf([]byte("{not json"))}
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
func TestWorkRuleConsumer_WorksWithoutAnObserver(t *testing.T) {
	g, _ := workRuleGoldens(t)
	h := newWorkRuleHarness(t)
	h.consumer.observer = nil
	h.handle(t, g)
	h.handle(t, []byte("{not json"))
	if len(h.copy.rows) != 1 || len(h.dlq.written) != 1 {
		t.Fatalf("rows %d, dead-lettered %d; want 1 and 1", len(h.copy.rows), len(h.dlq.written))
	}
}

// The consumer joins the group it was built with: the operator's value, not the
// qualification consumer's, and dead letters go to <topic>.dlq.
func TestWorkRuleConsumer_JoinsItsOwnGroupAndDeadLettersToTheTopicsDlq(t *testing.T) {
	c := NewWorkRuleConsumer([]string{"localhost:9092"}, WorkRuleTopic, "workforce-work-rules-itest", &usecases.RecordWorkRulePolicy{}, nil, nil)
	defer func() { _ = c.Close() }()
	if got := c.Group(); got != "workforce-work-rules-itest" {
		t.Fatalf("Group() = %q, want the group it was built with", got)
	}
	w, ok := c.dlq.(*segmentio.Writer)
	if !ok || w.Topic != "warehouse.workforce-scheduling.events.dlq" {
		t.Fatalf("the dead-letter sink is %T on %v, want the kafka writer on warehouse.workforce-scheduling.events.dlq", c.dlq, w)
	}
}

// Observability standard: logs carry no site, no raw line break, and no database
// text, whatever the event or the store says.
func TestWorkRuleConsumer_LogsCarryNoSiteNoLineBreakAndNoDatabaseText(t *testing.T) {
	g, _ := workRuleGoldens(t)
	const secret = "SECRET-SITE-9"
	rec := newCRLFRecorder()
	h := newWorkRuleHarnessLogging(t, slog.New(rec))
	h.copy.saveErr = &pgconn.PgError{Code: "08006", Message: "Key (site)=(" + secret + ") " + crlfForged}
	h.copy.failFirst = 2
	if err := h.handleWithin(t, withSite(t, g, secret)); err != nil {
		t.Fatal(err)
	}
	h.handle(t, edited(t, withSite(t, g, secret+crlfForged), func(ev, _ map[string]any) { ev["id"] = "poison-" + crlfForged; ev["dataschema"] = "x" + crlfForged }))
	rec.assertNoLineBreaks(t, 4)
	rec.mu.Lock()
	defer rec.mu.Unlock()
	for _, r := range *rec.records {
		all := r.Message
		r.Attrs(func(a slog.Attr) bool { all += " " + a.Key + "=" + a.Value.String(); return true })
		if strings.Contains(all, secret) {
			t.Errorf("a log record carries the site: %q", all)
		}
	}
}
