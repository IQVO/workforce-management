package main

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/claudioed/workforce-management/internal/composition"
)

// LABOR_PERFORMANCE_MODE values. kafka-cache (the default) feeds the measured
// rate from an event-fed local cache of labor-performance's
// TaskPerformanceRecorded (ADR 0019); http is the REST rollback of that edge
// (docs/rollback-switches.md R10), a REST sync edge that ADR-0038 leaves
// unchanged. The permissive no-op is gone.
const (
	laborModeKafkaCache = "kafka-cache"
	laborModeHTTP       = "http"
)

// bootConfig is the mandatory configuration of cmd/workforce: real Postgres
// and real Kafka, with no default and no degraded mode behind any of it.
type bootConfig struct {
	databaseURL string
	brokers     []string
	// laborMode is the validated LABOR_PERFORMANCE_MODE; laborBaseURL is only
	// meaningful in http mode.
	laborMode    string
	laborBaseURL string
	// labourPlanGroup is LABOUR_PLAN_CONSUMER_GROUP: the stable, shared group
	// of the always-on labour-plan consumer (ADR 0043).
	labourPlanGroup string
	// qualificationGroup is QUALIFICATION_CONSUMER_GROUP: the stable, shared
	// group of the qualification consumer (ADR 0047). OPTIONAL: unset means the
	// consumer is not started and the AssignLabor gate reads an empty copy, so a
	// release can ship before the topic and the group exist.
	qualificationGroup string
	// workRuleGroup is WORK_RULE_CONSUMER_GROUP: the stable, shared group of the
	// work-rule consumer (ADR 0051), a group of its own on the topic the
	// qualification consumer also reads. OPTIONAL: unset means the consumer is not
	// started and MAX_HOURS_PER_SHIFT is the only hours cap, so a release can ship
	// before the topic and the group exist.
	workRuleGroup string
	// moveRecommendations is MOVE_RECOMMENDATIONS_ENABLED (ADR 0049), default
	// false.
	moveRecommendations bool
}

// errNoLabourPlanGroup names the required group of the labour-plan consumer.
var errNoLabourPlanGroup = errors.New("LABOUR_PLAN_CONSUMER_GROUP is required: the stable Kafka group id of the labour-plan consumer (ADR 0043); there is no default")

// checkLaborPerformanceMode validates LABOR_PERFORMANCE_MODE (already
// defaulted to kafka-cache by the caller).
func checkLaborPerformanceMode(mode, baseURL string) error {
	if mode == laborModeKafkaCache {
		return nil
	}
	if mode == laborModeHTTP {
		if baseURL == "" {
			return errors.New("LABOR_PERFORMANCE_MODE=http requires LABOR_PERFORMANCE_BASE_URL")
		}
		return nil
	}
	if mode == "permissive" {
		return errors.New("LABOR_PERFORMANCE_MODE=permissive is not supported: this context runs on real Kafka (use kafka-cache, the default)")
	}
	return fmt.Errorf("unknown LABOR_PERFORMANCE_MODE %q (want kafka-cache, or http as the REST rollback)", mode)
}

// loadBootConfig reads and validates the mandatory environment. Every problem
// is reported at once, each naming its variable, so the process fails fast at
// boot, before it opens a connection or binds the listener.
func loadBootConfig() (bootConfig, error) {
	cfg := bootConfig{
		databaseURL:        os.Getenv("DATABASE_URL"),
		brokers:            composition.ParseBrokers(os.Getenv("KAFKA_BROKERS")),
		laborMode:          envOrDefault("LABOR_PERFORMANCE_MODE", laborModeKafkaCache),
		laborBaseURL:       os.Getenv("LABOR_PERFORMANCE_BASE_URL"),
		labourPlanGroup:    strings.TrimSpace(os.Getenv("LABOUR_PLAN_CONSUMER_GROUP")),
		qualificationGroup: strings.TrimSpace(os.Getenv("QUALIFICATION_CONSUMER_GROUP")),
		workRuleGroup:      strings.TrimSpace(os.Getenv("WORK_RULE_CONSUMER_GROUP")),
	}
	var errs []error
	if v := strings.TrimSpace(os.Getenv("MOVE_RECOMMENDATIONS_ENABLED")); v != "" {
		on, err := strconv.ParseBool(v)
		if err != nil {
			errs = append(errs, errors.New("MOVE_RECOMMENDATIONS_ENABLED must be true or false"))
		}
		cfg.moveRecommendations = on
	}
	if cfg.databaseURL == "" {
		errs = append(errs, composition.ErrNoDatabase)
	}
	if len(cfg.brokers) == 0 {
		errs = append(errs, composition.ErrNoBrokers)
	}
	if cfg.labourPlanGroup == "" {
		errs = append(errs, errNoLabourPlanGroup)
	}
	errs = append(errs,
		composition.CheckEventPublisher(os.Getenv("EVENT_PUBLISHER")),
		composition.CheckCatalogueSource(os.Getenv("PATH_CATALOGUE_SOURCE")),
		checkLaborPerformanceMode(cfg.laborMode, cfg.laborBaseURL),
	)
	if err := errors.Join(errs...); err != nil {
		return bootConfig{}, fmt.Errorf("invalid configuration: %w", err)
	}
	return cfg, nil
}
