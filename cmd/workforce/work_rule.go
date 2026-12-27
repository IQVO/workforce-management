package main

import (
	"context"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/workforce-management/internal/adapters/decodeerr"
	inboundkafka "github.com/claudioed/workforce-management/internal/adapters/inbound/kafka"
	"github.com/claudioed/workforce-management/internal/adapters/outbound/postgres"
	"github.com/claudioed/workforce-management/internal/adapters/outbound/telemetry"
	"github.com/claudioed/workforce-management/internal/application/ports"
	"github.com/claudioed/workforce-management/internal/application/usecases"
	"github.com/claudioed/workforce-management/internal/composition"
)

// newWorkRuleObserver wires the work-rule counters the hours cap and the consumer
// share (ADR 0051). Errors are non-fatal: nil means "not observed".
func newWorkRuleObserver(logger *slog.Logger) ports.WorkRuleObserver {
	observer, err := telemetry.NewWorkRuleObserver()
	if err != nil {
		logger.Warn("work-rule metrics unavailable; the hours cap will run without them", "error", decodeerr.Describe(err))
		return nil
	}
	return observer
}

// schedulingCopies is what the two consumers of workforce-scheduling's topic give
// run(): the observer the AssignLabor gate shares with the qualification consumer,
// the hours-cap resolver over the work-rule copy, the consumers (nil while their
// group is unset) and what stops them.
type schedulingCopies struct {
	qualObserver        ports.QualificationObserver
	qualification       *inboundkafka.QualificationConsumer
	cancelQualification context.CancelFunc
	workRules           *usecases.WorkRuleCap
	workRule            *inboundkafka.WorkRuleConsumer
	cancelWorkRule      context.CancelFunc
}

// wireSchedulingCopies wires both copies of workforce-scheduling's events and
// starts their consumers, each on its own group.
func wireSchedulingCopies(cfg bootConfig, pool *pgxpool.Pool, repos *workforceRepos, logger *slog.Logger) schedulingCopies {
	s := schedulingCopies{}
	s.qualObserver, s.qualification, s.cancelQualification = wireQualifications(cfg, pool, repos, logger)
	s.workRules, s.workRule, s.cancelWorkRule = wireWorkRules(cfg, pool, repos, logger)
	return s
}

// cancel stops both consumers' Run goroutines (idempotent).
func (s schedulingCopies) cancel() {
	s.cancelQualification()
	s.cancelWorkRule()
}

// wireWorkRules builds the cap resolver the three use cases share and starts the
// consumer that fills its copy (nil, with a no-op cancel, while its group is
// unset). The resolver reads the copy whether or not the consumer runs: with an
// empty copy every site falls back to MAX_HOURS_PER_SHIFT, as before.
func wireWorkRules(cfg bootConfig, pool *pgxpool.Pool, repos *workforceRepos, logger *slog.Logger) (*usecases.WorkRuleCap, *inboundkafka.WorkRuleConsumer, context.CancelFunc) {
	observer := newWorkRuleObserver(logger)
	consumer, cancel := startWorkRuleConsumer(cfg, pool, repos.workRules, repos.uow, observer, logger)
	return &usecases.WorkRuleCap{Policies: repos.workRules, Observer: observer}, consumer, cancel
}

// newWorkRuleRecorder is the use case the consumer applies each message with: the
// copy, the claim store and the unit of work that brackets both, so a failed save
// releases the claim and the redelivery is applied again.
func newWorkRuleRecorder(policies ports.WorkRulePolicyCopy, processed ports.ProcessedEvents, uow ports.UnitOfWork) *usecases.RecordWorkRulePolicy {
	return &usecases.RecordWorkRulePolicy{Policies: policies, Processed: processed, UnitOfWork: uow}
}

// startWorkRuleConsumer builds and starts the work-rule consumer of ADR 0051: it
// keeps site_work_rule_policy, the local copy of workforce-scheduling's
// WorkRulePolicyChanged, on the stable group WORK_RULE_CONSUMER_GROUP, a group of
// its own (the qualification consumer reads the same topic under another). Like
// the qualification consumer it is OFF until that variable is set (nothing is
// deployed on the producer's side yet, and an image must not fail to boot for a
// topic that does not exist): it returns a nil consumer and a no-op cancel. Only
// this API binary starts it: cmd/mcp and cmd/a2a read the copy and never consume.
// The claim on the CloudEvents id and the save share one unit of work.
func startWorkRuleConsumer(cfg bootConfig, pool *pgxpool.Pool, policies ports.WorkRulePolicyCopy, uow ports.UnitOfWork, observer ports.WorkRuleObserver, logger *slog.Logger) (*inboundkafka.WorkRuleConsumer, context.CancelFunc) {
	if cfg.workRuleGroup == "" {
		logger.Info("work-rule consumer disabled: WORK_RULE_CONSUMER_GROUP is not set; MAX_HOURS_PER_SHIFT is the only hours cap", "topic", inboundkafka.WorkRuleTopic)
		return nil, func() {}
	}
	ctx, cancel := context.WithCancel(context.Background())
	record := newWorkRuleRecorder(policies, postgres.NewWorkRuleConsumedEvents(pool), uow)
	consumer := inboundkafka.NewWorkRuleConsumer(cfg.brokers, inboundkafka.WorkRuleTopic, cfg.workRuleGroup, record, observer, logger)
	go func() {
		logger.Info("work-rule consumer running", "topic", inboundkafka.WorkRuleTopic, "group", cfg.workRuleGroup)
		composition.RunConsumer(ctx, logger, "work-rule", consumer.Run)
	}()
	return consumer, cancel
}
