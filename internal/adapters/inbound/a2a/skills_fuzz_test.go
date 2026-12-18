package a2a

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
)

// FuzzParseSkillRequest: any text part either parses to a request that names a skill or is
// answered as a 400 malformed-request problem; never a panic, never another status.
func FuzzParseSkillRequest(f *testing.F) {
	for _, s := range []string{
		``, `{}`, `{"skill":"staffing_status","arguments":{}}`, `{"skill":"assign_labor"}}`,
		`{"skill":"x","extra":1}`, `[1]`, `null`, `not json`, "{\"skill\":\"\u0000\"}",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, text string) {
		ec := &a2asrv.ExecutorContext{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart(text))}
		req, p := parseSkillRequest(ec)
		if p != nil {
			if p.Status != 400 {
				t.Fatalf("malformed request answered with status %d: %+v", p.Status, p)
			}
			return
		}
		if req.Skill == "" {
			t.Fatalf("parseSkillRequest accepted %q with no skill", text)
		}
		if !json.Valid([]byte(text)) {
			t.Fatalf("parseSkillRequest accepted invalid JSON %q", text)
		}
	})
}

var fuzzedSkills = []string{skillStaffingStatus, skillAssignLabor, "not_a_skill"}

// FuzzRunSkillArguments: any argument bytes for any skill, run over the real use cases on
// in-memory repositories with a seeded plan and associate, never panic and are answered as data
// or as a classified problem (400/404/409): a 500 or 503 would mean an unclassified error escaped
// (the in-memory dependencies never fail).
func FuzzRunSkillArguments(f *testing.F) {
	f.Add(uint8(0), []byte(`{"siteCode":"WH1","shiftId":"S1","pathId":"pack"}`))
	f.Add(uint8(0), []byte(`{"siteCode":"WH1","shiftId":"S1","pathId":"pack","charge":100,"plannedRate":10}`))
	f.Add(uint8(0), []byte(`{"siteCode":"WH1","shiftId":"S1","pathId":"pack","charge":100}`))
	f.Add(uint8(0), []byte(`{"siteCode":"WH1","shiftId":"S1","pathId":"pack","charge":1e999,"plannedRate":-1}`))
	f.Add(uint8(1), []byte(`{"associateId":"a1","pathId":"pack"}`))
	f.Add(uint8(1), []byte(`{"associateId":"a1","pathId":"pick","agentId":"ag","proposalId":"p","approvedBy":"me"}`))
	f.Add(uint8(1), []byte(`{"associateId":"ghost","pathId":"pack"}`))
	f.Add(uint8(1), []byte(`{"associateId":"a1","pathId":"pack","agentId":"`+strings.Repeat("a", 200)+`"}`))
	f.Add(uint8(2), []byte(`{}`))
	f.Add(uint8(0), []byte(`{}}`))
	f.Fuzz(func(t *testing.T, skillIdx uint8, args []byte) {
		h := newHarness(t, true)
		h.seedPlan(t, "WH1", "S1", "pack", 3)
		h.seedAssociate(t, "a1", "pack")
		skill := fuzzedSkills[int(skillIdx)%len(fuzzedSkills)]
		dto, p := run(h.deps, context.Background(), skillRequest{Skill: skill, Arguments: args})
		if p != nil {
			switch p.Status {
			case 400, 404, 409:
			default:
				t.Fatalf("skill %s with %q answered an unclassified problem: %+v", skill, args, p)
			}
			return
		}
		if dto.Summary() == "" {
			t.Fatalf("skill %s with %q answered success with an empty summary", skill, args)
		}
	})
}
