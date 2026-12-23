//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"gopkg.in/yaml.v3"

	"github.com/claudioed/workforce-management/internal/adapters/kafka/cloudevents"
)

// The qualification copy end to end: the real entry point (run, in-process) on
// real Postgres and Kafka, fed with workforce-scheduling's OWN golden messages
// (the examples of the pinned contract), read back from Postgres and through the
// AssignLabor REST gate, with a poison message, a stale grant, a duplicate and a
// restart in between.

const (
	topicQualification    = "warehouse.workforce-scheduling.events"
	topicQualificationDLQ = topicQualification + ".dlq"
	pinnedScheduling      = "../../internal/adapters/inbound/kafka/testdata/workforce-scheduling.asyncapi.yaml"
)

// goldenExamples reads the producer's examples out of the pinned contract.
func goldenExamples(t *testing.T) map[string][]byte {
	t.Helper()
	raw, err := os.ReadFile(pinnedScheduling)
	if err != nil {
		t.Fatal(err)
	}
	var spec struct {
		Components struct {
			Messages map[string]struct {
				Examples []struct {
					Name    string         `yaml:"name"`
					Payload map[string]any `yaml:"payload"`
				} `yaml:"examples"`
			} `yaml:"messages"`
		} `yaml:"components"`
	}
	if err := yaml.Unmarshal(raw, &spec); err != nil {
		t.Fatal(err)
	}
	out := map[string][]byte{}
	for msg, m := range spec.Components.Messages {
		for _, ex := range m.Examples {
			b, err := json.Marshal(ex.Payload)
			if err != nil {
				t.Fatal(err)
			}
			out[msg+"/"+ex.Name] = b
		}
	}
	return out
}

// derive edits a golden message: the new id and whatever edit changes in data.
func derive(t *testing.T, raw []byte, id string, edit func(data map[string]any)) []byte {
	t.Helper()
	var ev map[string]any
	if err := json.Unmarshal(raw, &ev); err != nil {
		t.Fatal(err)
	}
	ev["id"] = id
	data := ev["data"].(map[string]any)
	edit(data)
	// The producer's subject is always the associate id: a derived event for
	// another associate carries that associate's id as its subject too.
	ev["subject"] = data["associate_id"]
	out, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// publishQualification writes a raw message the way the producer's relay does:
// key = the associate id, structured-mode content-type header.
func publishQualification(t *testing.T, brokers []string, key string, raw []byte) {
	t.Helper()
	w := &kafkago.Writer{Addr: kafkago.TCP(brokers...), Topic: topicQualification, RequiredAcks: kafkago.RequireAll, BatchTimeout: 10 * time.Millisecond}
	defer w.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := w.WriteMessages(ctx, kafkago.Message{Key: []byte(key), Value: raw, Headers: []kafkago.Header{cloudevents.ContentTypeHeader()}}); err != nil {
		t.Fatalf("publish to %s: %v", topicQualification, err)
	}
}

type qualificationRow struct {
	version    int
	revoked    bool
	from, till string
}

func (v pgView) qualification(associate, name string) (qualificationRow, bool) {
	v.t.Helper()
	var r qualificationRow
	err := v.pool.QueryRow(context.Background(), `
		SELECT version, revoked, COALESCE(to_char(valid_from, 'YYYY-MM-DD'), ''), COALESCE(to_char(valid_until, 'YYYY-MM-DD'), '')
		FROM associate_qualifications WHERE associate_id = $1 AND name = $2`, associate, name).Scan(&r.version, &r.revoked, &r.from, &r.till)
	return r, err == nil
}

func waitQualification(t *testing.T, db pgView, associate, name string, version int) qualificationRow {
	t.Helper()
	var row qualificationRow
	waitFor(t, 90*time.Second, fmt.Sprintf("the copy to hold %s at version %d", name, version), func() bool {
		var ok bool
		row, ok = db.qualification(associate, name)
		return ok && row.version == version
	})
	return row
}

func TestQualificationCopyOnRealPostgresAndKafka(t *testing.T) {
	_, dbURL := startPostgres(t)
	_, brokers := startKafka(t)
	// Every topic is created before the service writes (fleet kafka-testing rule),
	// the dead-letter topic included.
	for _, topic := range []string{topicCatalogue, topicLabor, topicQualification, topicQualificationDLQ} {
		createTopic(t, brokers, topic)
	}
	t.Setenv("QUALIFICATION_CONSUMER_GROUP", "workforce-itest-qualifications")
	e := newEnv(t, dbURL, brokers, capacityStandIn(t))
	db := newPGView(t, dbURL)
	golden := goldenExamples(t)

	s := e.start(t)
	phaseQualificationSetup(t, s, brokers)
	forklift := phaseGoldenMessages(t, brokers, db, golden)
	phaseNoiseAndGate(t, s, brokers, db, golden, forklift)
	phaseOnlyTheQualificationGroupCommits(t, brokers, "workforce-itest-qualifications")
	phaseQualificationRestart(t, e, s, brokers, db, golden, forklift)
}

// phaseQualificationSetup: the gate resolves the path family through the
// catalogue, so PACK must be known; two associates start a shift with no
// certification and are refused PACK until a qualification arrives.
func phaseQualificationSetup(t *testing.T, s *service, brokers []string) {
	t.Helper()
	produceForeign(t, brokers, topicCatalogue, "/warehouse/process-path-management", cloudevents.TypeProcessPathCreated, "PACK",
		map[string]any{"path_id": "PACK", "match_prefix": "pack", "direct": true, "required_capabilities": []string{"pack"}})
	for _, id := range []string{"EMP-1042", "EMP-2000"} {
		s.call(http.MethodPost, "/associates/"+id+"/shift-starts", `{"certifications":[],"siteCode":"WH1"}`, http.StatusCreated)
	}
	waitFor(t, 60*time.Second, "the catalogue consumer to learn PACK (the gate refuses, no more unknown-path)", func() bool {
		status, _ := s.try(http.MethodPost, "/associates/EMP-1042/assignments", `{"pathId":"PACK"}`, nil)
		return status == http.StatusConflict
	})
}

// phaseGoldenMessages publishes the producer's four golden messages in the order
// it raises them and reads the copy back from Postgres. It returns the forklift row.
func phaseGoldenMessages(t *testing.T, brokers []string, db pgView, golden map[string][]byte) qualificationRow {
	t.Helper()
	granted, noExpiry, renewed, revoked := golden["QualificationGranted/granted"], golden["QualificationGranted/no-expiry"], golden["QualificationGranted/renewed"], golden["QualificationRevoked/revoked"]
	if granted == nil || noExpiry == nil || renewed == nil || revoked == nil {
		t.Fatalf("the pinned contract lost an example: %d examples", len(golden))
	}
	for _, raw := range [][]byte{granted, noExpiry, renewed, revoked} {
		publishQualification(t, brokers, "EMP-1042", raw)
	}
	forklift := waitQualification(t, db, "EMP-1042", "forklift", 4)
	if forklift != (qualificationRow{version: 4, from: "2026-12-01", till: "2028-11-30"}) {
		t.Fatalf("forklift = %+v, want the renewed window at version 4", forklift)
	}
	if tomb := waitQualification(t, db, "EMP-1042", "Pick-Ünï", 5); tomb != (qualificationRow{version: 5, revoked: true}) {
		t.Fatalf("Pick-Ünï = %+v, want the revocation at version 5 with no window", tomb)
	}
	return forklift
}

// phaseNoiseAndGate sends a duplicate (same id), a stale grant (older version,
// new id), a type of the same topic that is not ours and a poison message, then
// the grants the gate needs. The last grants are the sentinel: once they are
// applied everything before them on the partition was handled.
func phaseNoiseAndGate(t *testing.T, s *service, brokers []string, db pgView, golden map[string][]byte, forklift qualificationRow) {
	t.Helper()
	granted, noExpiry := golden["QualificationGranted/granted"], golden["QualificationGranted/no-expiry"]
	publishQualification(t, brokers, "EMP-1042", granted)
	publishQualification(t, brokers, "EMP-1042", derive(t, granted, "stale-grant", func(d map[string]any) { d["valid_until"] = "2026-12-02" }))
	publishQualification(t, brokers, "EMP-1042", golden["ShiftScheduled/scheduled"])
	publishQualification(t, brokers, "EMP-1042", []byte("{not json"))
	assertGateRefuses(t, s, "EMP-1042", "before the gate's own grant")
	publishQualification(t, brokers, "EMP-1042", derive(t, noExpiry, "gate-grant", func(d map[string]any) {
		d["qualification"], d["valid_from"], d["version"] = "pack", "2020-01-01", 9
	}))
	publishQualification(t, brokers, "EMP-2000", derive(t, noExpiry, "case-grant", func(d map[string]any) {
		d["associate_id"], d["qualification"], d["valid_from"], d["version"] = "EMP-2000", "Pack", "2020-01-01", 3
	}))
	waitQualification(t, db, "EMP-1042", "pack", 9)
	waitQualification(t, db, "EMP-2000", "Pack", 3)

	if row, _ := db.qualification("EMP-1042", "forklift"); row != forklift {
		t.Fatalf("a duplicate or stale message changed the copy: %+v", row)
	}
	if n := db.count(`SELECT count(*) FROM qualification_consumed_events`); n != 7 {
		t.Fatalf("claimed %d event ids, want 7 (4 golden + stale + 2 grants; the duplicate, the other type and the poison claim nothing)", n)
	}
	dlq := consume(t, brokers, topicQualificationDLQ, 1)
	if string(dlq[0].Value) != "{not json" {
		t.Fatalf("the dead letter holds %q, want the poison message", dlq[0].Value)
	}
	noMoreMessages(t, brokers, topicQualificationDLQ, 1)

	// The gate: the copy qualifies exact "pack" through the REST path, "Pack" does not.
	s.call(http.MethodPost, "/associates/EMP-1042/assignments", `{"pathId":"PACK"}`, http.StatusCreated)
	assertGateRefuses(t, s, "EMP-2000", "a qualification spelled Pack")
}

// phaseOnlyTheQualificationGroupCommits asks the broker which groups hold a
// committed offset on the qualification topic: the group named by
// QUALIFICATION_CONSUMER_GROUP does (the consumer joined it and committed what it
// applied) and the labour-plan group, a different value, does not. A consumer
// built with the wrong group would apply every message all the same, so only the
// broker's own record of the groups can tell.
func phaseOnlyTheQualificationGroupCommits(t *testing.T, brokers []string, qualificationGroup string) {
	t.Helper()
	labourGroup := os.Getenv("LABOUR_PLAN_CONSUMER_GROUP")
	if labourGroup == "" || labourGroup == qualificationGroup {
		t.Fatalf("the test needs two different groups, got labour-plan %q and qualification %q", labourGroup, qualificationGroup)
	}
	client := &kafkago.Client{Addr: kafkago.TCP(brokers...), Timeout: 10 * time.Second}
	committed := func(group string) int64 {
		resp, err := client.OffsetFetch(context.Background(), &kafkago.OffsetFetchRequest{GroupID: group, Topics: map[string][]int{topicQualification: {0}}})
		if err != nil {
			t.Fatalf("offset fetch for %s: %v", group, err)
		}
		for _, p := range resp.Topics[topicQualification] {
			if p.Partition == 0 {
				return p.CommittedOffset
			}
		}
		return -1
	}
	waitFor(t, 60*time.Second, "the qualification group to hold a committed offset on its topic", func() bool { return committed(qualificationGroup) > 0 })
	if got := committed(labourGroup); got > 0 {
		t.Fatalf("the labour-plan group %q holds offset %d on %s: the qualification consumer joined the wrong group", labourGroup, got, topicQualification)
	}
}

// phaseQualificationRestart restarts on the same group and database:
// re-delivered history is claimed already, nothing changes, and a new event is
// still applied.
func phaseQualificationRestart(t *testing.T, e env, s *service, brokers []string, db pgView, golden map[string][]byte, forklift qualificationRow) {
	t.Helper()
	before := db.count(`SELECT count(*) FROM qualification_consumed_events`)
	s.stop()
	s = e.start(t)
	for _, name := range []string{"QualificationGranted/granted", "QualificationGranted/no-expiry", "QualificationGranted/renewed", "QualificationRevoked/revoked"} {
		publishQualification(t, brokers, "EMP-1042", golden[name])
	}
	publishQualification(t, brokers, "EMP-2000", derive(t, golden["QualificationGranted/no-expiry"], "after-restart", func(d map[string]any) {
		d["associate_id"], d["qualification"], d["valid_from"], d["version"] = "EMP-2000", "pack", "2020-01-01", 4
	}))
	waitQualification(t, db, "EMP-2000", "pack", 4)
	if n := db.count(`SELECT count(*) FROM qualification_consumed_events`); n != before+1 {
		t.Fatalf("claims after the restart = %d, want %d: only the new event is claimed", n, before+1)
	}
	if row, _ := db.qualification("EMP-1042", "forklift"); row != forklift {
		t.Fatalf("the restart changed the copy: %+v", row)
	}
	s.call(http.MethodPost, "/associates/EMP-2000/assignments", `{"pathId":"PACK"}`, http.StatusCreated)
}

func assertGateRefuses(t *testing.T, s *service, associate, why string) {
	t.Helper()
	if status, body := s.try(http.MethodPost, "/associates/"+associate+"/assignments", `{"pathId":"PACK"}`, nil); status != http.StatusConflict {
		t.Fatalf("assigning %s to PACK (%s) = %d %s, want 409 certification-required", associate, why, status, body)
	}
}
