package main

import (
	"context"
	"testing"

	"github.com/claudioed/workforce-management/internal/application/usecases"
	"github.com/claudioed/workforce-management/internal/domain/shared"
	"github.com/claudioed/workforce-management/internal/domain/workrule"
)

// WORK_RULE_CONSUMER_GROUP is optional: unset or blank leaves the consumer off
// and never fails the boot; a set value is trimmed and starts it.
func TestLoadBootConfigWorkRuleGroupIsOptional(t *testing.T) {
	for _, tc := range []struct{ name, value, want string }{
		{"unset", "", ""},
		{"blank", "   ", ""},
		{"set", "workforce-management-work-rules", "workforce-management-work-rules"},
		{"padded", "  g-w \n", "g-w"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setBootEnv(t)
			t.Setenv("WORK_RULE_CONSUMER_GROUP", tc.value)
			cfg, err := loadBootConfig()
			if err != nil || cfg.workRuleGroup != tc.want {
				t.Fatalf("group = %q, err %v; want %q and no error", cfg.workRuleGroup, err, tc.want)
			}
		})
	}
}

// With no group the consumer is not built and the stop function is safe to call.
func TestStartWorkRuleConsumerIsOffWithoutAGroup(t *testing.T) {
	consumer, cancel := startWorkRuleConsumer(bootConfig{}, nil, nil, nil, nil, quietLogger())
	if consumer != nil || cancel == nil {
		t.Fatalf("consumer %v, cancel nil %v; want no consumer and a no-op cancel", consumer, cancel == nil)
	}
	cancel()
	consumerStopper(func() {}, nil, func() {}, nil, func() {}, nil, func() {}, nil, cancel, consumer)()
}

// Each consumer of the topic joins its own group and no other: a work-rule
// consumer on the qualification group (or the reverse) would split one group's
// partitions between two kinds of handler and drop messages. Setting one group
// starts only that consumer.
func TestWorkRuleConsumerJoinsItsOwnGroupOnly(t *testing.T) {
	cfg := bootConfig{brokers: []string{"127.0.0.1:1"}, workRuleGroup: "g-work-rules", qualificationGroup: "g-qualifications", labourPlanGroup: "g-labour-plans"}
	consumer, cancel := startWorkRuleConsumer(cfg, nil, nil, nil, nil, quietLogger())
	defer cancel()
	if consumer == nil {
		t.Fatal("no consumer with WORK_RULE_CONSUMER_GROUP set")
	}
	defer func() { _ = consumer.Close() }()
	if got := consumer.Group(); got != "g-work-rules" {
		t.Fatalf("the consumer joins group %q, want WORK_RULE_CONSUMER_GROUP (g-work-rules)", got)
	}

	qualOnly, cancelQ := startWorkRuleConsumer(bootConfig{brokers: cfg.brokers, qualificationGroup: "g-qualifications"}, nil, nil, nil, nil, quietLogger())
	defer cancelQ()
	if qualOnly != nil {
		t.Fatal("QUALIFICATION_CONSUMER_GROUP alone started the work-rule consumer")
	}
	workOnly, cancelW := startQualificationConsumer(bootConfig{brokers: cfg.brokers, workRuleGroup: "g-work-rules"}, nil, nil, nil, nil, quietLogger())
	defer cancelW()
	if workOnly != nil {
		t.Fatal("WORK_RULE_CONSUMER_GROUP alone started the qualification consumer")
	}
}

// Shutdown cancels the work-rule consumer too, before the pool closes.
func TestConsumerStopperCancelsTheWorkRuleConsumer(t *testing.T) {
	var catalogue, rate, labour, qualification, workRule int
	consumerStopper(func() { catalogue++ }, nil, func() { rate++ }, nil, func() { labour++ }, nil, func() { qualification++ }, nil, func() { workRule++ }, nil)()
	if catalogue != 1 || rate != 1 || labour != 1 || qualification != 1 || workRule != 1 {
		t.Fatalf("cancels catalogue=%d rate=%d labour=%d qualification=%d workRule=%d, want 1 each", catalogue, rate, labour, qualification, workRule)
	}
}

// The API reads the same copy the consumer writes in the three use cases that
// hold the hours cap, with the environment limit passed alongside as the
// fallback (ADR 0051): without the resolver every policy that arrives would be
// ignored.
func TestNewOLTPHandlerWiresTheWorkRuleCapIntoTheThreeUseCases(t *testing.T) {
	resolver := &usecases.WorkRuleCap{}
	h := newOLTPHandler(oltpHandlerDeps{workRules: resolver, maxHoursPerShift: 7.5, logger: quietLogger()})
	if h.AssignLabor.WorkRules != resolver || h.EndAssociateShift.WorkRules != resolver || h.CommitShiftPlan.WorkRules != resolver {
		t.Error("AssignLabor, EndAssociateShift and CommitShiftPlan must share the composed work-rule cap")
	}
	if h.AssignLabor.MaxHoursPerShift != 7.5 || h.EndAssociateShift.MaxHoursPerShift != 7.5 || h.CommitShiftPlan.MaxHoursPerShift != 7.5 {
		t.Error("MAX_HOURS_PER_SHIFT must stay wired as the fallback of every use case")
	}
}

type stubWorkRuleCopy struct{}

func (stubWorkRuleCopy) Find(context.Context, shared.SiteCode) (workrule.Policy, bool, error) {
	return workrule.Policy{}, false, nil
}
func (stubWorkRuleCopy) Save(context.Context, workrule.Policy) (bool, error) { return false, nil }

// The recorder brackets the claim and the save in the composed unit of work and
// uses the composed copy and claim store; without the unit of work a failed save
// would leave its claim behind and the redelivery would be dropped as a duplicate.
func TestNewWorkRuleRecorderCarriesTheCopyTheClaimsAndTheUnitOfWork(t *testing.T) {
	copyRepo, claims, uow := stubWorkRuleCopy{}, stubClaims{}, stubUnitOfWork{}
	uc := newWorkRuleRecorder(copyRepo, claims, uow)
	if uc.Policies != copyRepo || uc.Processed != claims || uc.UnitOfWork != uow {
		t.Fatalf("recorder = %+v, want the composed copy, claims and unit of work", uc)
	}
}
