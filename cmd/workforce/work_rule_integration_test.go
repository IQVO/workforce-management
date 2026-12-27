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

	"github.com/claudioed/workforce-management/internal/adapters/kafka/cloudevents"
)

// The work-rule copy end to end: the real entry point (run, in-process) on real
// Postgres and Kafka, fed with workforce-scheduling's OWN golden messages (the
// examples of the pinned contract), read back from Postgres and through the
// REST commit of a shift plan, whose hours bound is the cap (plannedHours <=
// plannedHeads x cap). No clock is involved: the cap is judged on the request.
// A duplicate, a stale version, a type that is not ours, a poison message and a
// restart are in between.

const workRuleGroupName = "workforce-itest-work-rules"

type workRuleRow struct{ minutes, version int }

func (v pgView) workRule(site string) (workRuleRow, bool) {
	v.t.Helper()
	var r workRuleRow
	err := v.pool.QueryRow(context.Background(), `SELECT max_shift_minutes, version FROM site_work_rule_policy WHERE site = $1`, site).Scan(&r.minutes, &r.version)
	return r, err == nil
}

func waitWorkRule(t *testing.T, db pgView, site string, want workRuleRow) {
	t.Helper()
	waitFor(t, 90*time.Second, fmt.Sprintf("the copy to hold %s at %+v", site, want), func() bool {
		row, ok := db.workRule(site)
		return ok && row == want
	})
}

// deriveWorkRule edits a golden message: the new id and whatever edit changes in
// data; the subject follows the site, as the producer's does.
func deriveWorkRule(t *testing.T, raw []byte, id string, edit func(data map[string]any)) []byte {
	t.Helper()
	var ev map[string]any
	if err := json.Unmarshal(raw, &ev); err != nil {
		t.Fatal(err)
	}
	ev["id"] = id
	data := ev["data"].(map[string]any)
	edit(data)
	ev["subject"] = data["site"]
	out, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func planBody(site, shift string, hours int) string {
	return fmt.Sprintf(`{"siteCode":%q,"shiftId":%q,"lines":[{"pathId":"PACK","plannedHeads":1,"plannedRate":30,"plannedHours":%d,"installedStations":5}]}`, site, shift, hours)
}

// commitPlan answers the HTTP status of committing one head for the hours.
func commitPlan(s *service, site, shift string, hours int) int {
	status, _ := s.try(http.MethodPost, "/shift-plans", planBody(site, shift, hours), nil)
	return status
}

func TestWorkRulePolicyCopyOnRealPostgresAndKafka(t *testing.T) {
	_, dbURL := startPostgres(t)
	_, brokers := startKafka(t)
	for _, topic := range []string{topicCatalogue, topicLabor, topicQualification, topicQualificationDLQ, topicEvents, topicAnalytics} {
		createTopic(t, brokers, topic)
	}
	t.Setenv("WORK_RULE_CONSUMER_GROUP", workRuleGroupName)
	e := newEnv(t, dbURL, brokers, capacityStandIn(t))
	db := newPGView(t, dbURL)
	golden := goldenExamples(t)
	defined, changed := golden["WorkRulePolicyChanged/defined"], golden["WorkRulePolicyChanged/changed"]
	if defined == nil || changed == nil {
		t.Fatalf("the pinned contract lost a WorkRulePolicyChanged example: %d examples", len(golden))
	}

	s := e.start(t)
	phaseWorkRuleSetup(t, s, brokers)
	phaseNoPolicyFallsBack(t, s)
	phaseDefinedPolicyIsAuthoritative(t, s, brokers, db, defined)
	phaseNoiseThenChange(t, s, brokers, db, golden, defined, changed)
	phaseOnlyTheWorkRuleGroupCommits(t, brokers)
	phaseWorkRuleRestart(t, e, s, brokers, db, defined)
}

// PACK must be in the catalogue for a plan to be committed: the plan is judged on
// the hours only once the catalogue consumer knows it (an unknown path is 400).
func phaseWorkRuleSetup(t *testing.T, s *service, brokers []string) {
	t.Helper()
	produceForeign(t, brokers, topicCatalogue, "/warehouse/process-path-management", cloudevents.TypeProcessPathCreated, "PACK",
		map[string]any{"path_id": "PACK", "match_prefix": "pack", "direct": true, "required_capabilities": []string{"pack"}})
	waitFor(t, 60*time.Second, "the catalogue consumer to learn PACK", func() bool {
		return commitPlan(s, "WH-PROBE", "probe", 100) == http.StatusConflict
	})
}

// With no policy anywhere the environment limit (8 hours) decides, exactly as
// before: 9 planned hours for one head are refused, 8 are accepted.
func phaseNoPolicyFallsBack(t *testing.T, s *service) {
	t.Helper()
	if got := commitPlan(s, "WH1", "fb-9", 9); got != http.StatusConflict {
		t.Fatalf("9 hours for 1 head with no policy = %d, want 409 (the fallback is 8)", got)
	}
	if got := commitPlan(s, "WH1", "fb-8", 8); got != http.StatusCreated {
		t.Fatalf("8 hours for 1 head with no policy = %d, want 201", got)
	}
}

// The golden definition (600 minutes) raises the cap of WH1 ABOVE the fallback:
// the policy is authoritative. WH2 has none and keeps the fallback.
func phaseDefinedPolicyIsAuthoritative(t *testing.T, s *service, brokers []string, db pgView, defined []byte) {
	t.Helper()
	publishQualification(t, brokers, "WH1", defined)
	waitWorkRule(t, db, "WH1", workRuleRow{minutes: 600, version: 1})
	for hours, want := range map[int]int{9: http.StatusCreated, 10: http.StatusCreated, 11: http.StatusConflict} {
		if got := commitPlan(s, "WH1", fmt.Sprintf("def-%d", hours), hours); got != want {
			t.Fatalf("%d hours for 1 head under a 600 minute policy = %d, want %d", hours, got, want)
		}
	}
	if got := commitPlan(s, "WH2", "other-9", 9); got != http.StatusConflict {
		t.Fatalf("a site with no policy keeps the fallback: 9 hours = %d, want 409", got)
	}
}

// A duplicate (same id), a stale version (new id), types of the same topic that
// are not ours, a poison message (961 minutes, outside the producer's 60..960);
// then the golden change, which is the sentinel: once it is applied everything
// before it on the partition was handled.
func phaseNoiseThenChange(t *testing.T, s *service, brokers []string, db pgView, golden map[string][]byte, defined, changed []byte) {
	t.Helper()
	publishQualification(t, brokers, "WH1", defined)
	publishQualification(t, brokers, "WH1", deriveWorkRule(t, defined, "stale-v1", func(d map[string]any) { d["max_shift_minutes"] = 960 }))
	publishQualification(t, brokers, "EMP-1042", golden["QualificationGranted/granted"])
	publishQualification(t, brokers, "WH1", golden["ShiftScheduled/scheduled"])
	publishQualification(t, brokers, "WH1", deriveWorkRule(t, defined, "too-long", func(d map[string]any) { d["max_shift_minutes"] = 961; d["version"] = 7 }))
	publishQualification(t, brokers, "WH1", changed)
	waitWorkRule(t, db, "WH1", workRuleRow{minutes: 480, version: 2})

	if n := db.count(`SELECT count(*) FROM work_rule_consumed_events`); n != 3 {
		t.Fatalf("claimed %d event ids, want 3 (defined, stale and changed; the duplicate, the other types and the poison claim nothing)", n)
	}
	dlq := consume(t, brokers, topicQualificationDLQ, 1)
	var ev struct{ ID string }
	if err := json.Unmarshal(dlq[0].Value, &ev); err != nil || ev.ID != "too-long" {
		t.Fatalf("the dead letter holds %s (%v), want the 961 minute message", dlq[0].Value, err)
	}
	noMoreMessages(t, brokers, topicQualificationDLQ, 1)

	// The change lowers the cap: 9 hours are refused again, 8 accepted.
	if got := commitPlan(s, "WH1", "chg-9", 9); got != http.StatusConflict {
		t.Fatalf("9 hours under a 480 minute policy = %d, want 409", got)
	}
	if got := commitPlan(s, "WH1", "chg-8", 8); got != http.StatusCreated {
		t.Fatalf("8 hours under a 480 minute policy = %d, want 201", got)
	}
}

// phaseOnlyTheWorkRuleGroupCommits asks the broker which groups hold a committed
// offset on the topic: WORK_RULE_CONSUMER_GROUP does, the labour-plan group (a
// different value) does not.
func phaseOnlyTheWorkRuleGroupCommits(t *testing.T, brokers []string) {
	t.Helper()
	labourGroup := os.Getenv("LABOUR_PLAN_CONSUMER_GROUP")
	if labourGroup == "" || labourGroup == workRuleGroupName {
		t.Fatalf("the test needs two different groups, got labour-plan %q and work-rule %q", labourGroup, workRuleGroupName)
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
	waitFor(t, 60*time.Second, "the work-rule group to hold a committed offset on its topic", func() bool { return committed(workRuleGroupName) > 0 })
	if got := committed(labourGroup); got > 0 {
		t.Fatalf("the labour-plan group %q holds offset %d on %s: the work-rule consumer joined the wrong group", labourGroup, got, topicQualification)
	}
}

// A restart on the same group and database: re-delivered history is claimed
// already, nothing changes, and a new event is still applied.
func phaseWorkRuleRestart(t *testing.T, e env, s *service, brokers []string, db pgView, defined []byte) {
	t.Helper()
	before := db.count(`SELECT count(*) FROM work_rule_consumed_events`)
	s.stop()
	s = e.start(t)
	publishQualification(t, brokers, "WH1", defined)
	publishQualification(t, brokers, "WH3", deriveWorkRule(t, defined, "after-restart", func(d map[string]any) { d["site"] = "WH3"; d["max_shift_minutes"] = 840 }))
	waitWorkRule(t, db, "WH3", workRuleRow{minutes: 840, version: 1})
	if n := db.count(`SELECT count(*) FROM work_rule_consumed_events`); n != before+1 {
		t.Fatalf("claims after the restart = %d, want %d: only the new event is claimed", n, before+1)
	}
	if row, _ := db.workRule("WH1"); row != (workRuleRow{minutes: 480, version: 2}) {
		t.Fatalf("the restart changed the copy: %+v", row)
	}
	if got := commitPlan(s, "WH3", "wh3-14", 14); got != http.StatusCreated {
		t.Fatalf("14 hours for 1 head under an 840 minute policy = %d, want 201", got)
	}
	if got := commitPlan(s, "WH1", "again-9", 9); got != http.StatusConflict {
		t.Fatalf("after the restart WH1 still judges by 480 minutes: 9 hours = %d, want 409", got)
	}
}
