package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
)

// CriteriaAdmin changes the failure-judgment flags in Unleash (repository.UnleashAdmin, GPU-438).
type CriteriaAdmin interface {
	RecoveryFlags(ctx context.Context) ([]model.UnleashFlag, error)
	Flag(ctx context.Context, key string) (model.UnleashFlag, error)
	SetEnabled(ctx context.Context, key string, on bool) error
	UpdateStrategy(ctx context.Context, key string, s model.UnleashStrategy) error
	FlagEvents(ctx context.Context, key string, limit int) ([]model.FlagEvent, error)
}

const (
	criteriaKeyPrefix = "recovery."
	flagLifetime      = 40 * 24 * time.Hour // ADR-55 6절: 만든 지 40일이면 폐기
	maxTestNames      = 20
	flagEventsShown   = 5
)

// AdminRecoveryCriteria lists every failure-judgment criterion: the flags in Unleash and the criteria the
// settings describe, so a flag without screen text or a described criterion without a flag shows up too.
func (s *JobService) AdminRecoveryCriteria(ctx context.Context) (model.AdminRecoveryCriteria, error) {
	out := model.AdminRecoveryCriteria{Status: "disabled", Criteria: []model.AdminCriterion{}}
	if s.criteriaAdmin == nil {
		return out, nil
	}
	flags, err := s.criteriaAdmin.RecoveryFlags(ctx)
	if err != nil {
		return out, upstream("read Unleash flags", err)
	}
	out.Status, out.UnleashURL = "available", s.cfg.UnleashUIURL
	seen := map[string]bool{}
	for _, f := range flags {
		seen[f.Key] = true
		c := s.describeCriterion(f)
		if events, err := s.criteriaAdmin.FlagEvents(ctx, f.Key, flagEventsShown); err == nil {
			c.Events = events
		}
		out.Criteria = append(out.Criteria, c)
	}
	for key, text := range s.cfg.Settings.RecoveryCriteria {
		if !seen[key] {
			out.Criteria = append(out.Criteria, model.AdminCriterion{Key: key, Title: text.Title, Baseline: text.Baseline,
				Candidate: text.Candidate, State: "missing_flag", Problem: "Unleash에 플래그가 없어 모든 작업이 기존 기준입니다",
				TestNames: []string{}, Events: []model.FlagEvent{}})
		}
	}
	sort.Slice(out.Criteria, func(i, j int) bool { return out.Criteria[i].Key < out.Criteria[j].Key })
	return out, nil
}

// UpdateRecoveryCriterion changes the switch, the test names or the rollout of one flag. Only flags with
// exactly ADR-55's two strategies are changed; anything else is left to the Unleash screen.
func (s *JobService) UpdateRecoveryCriterion(ctx context.Context, key, actor string, upd model.CriterionUpdate) (model.AdminCriterion, error) {
	if s.criteriaAdmin == nil {
		return model.AdminCriterion{}, &Error{Kind: KindConflict, Code: "FLAGS_DISABLED", Msg: "Unleash admin access is not configured"}
	}
	if !strings.HasPrefix(key, criteriaKeyPrefix) {
		return model.AdminCriterion{}, invalid("not a recovery criterion flag")
	}
	if upd.Enabled == nil && upd.TestNames == nil && upd.Rollout == nil {
		return model.AdminCriterion{}, invalid("nothing to change")
	}
	var names []string
	if upd.TestNames != nil {
		var err error
		if names, err = cleanTestNames(*upd.TestNames); err != nil {
			return model.AdminCriterion{}, err
		}
	}
	if upd.Rollout != nil && (*upd.Rollout < 0 || *upd.Rollout > 100) {
		return model.AdminCriterion{}, invalid("rollout must be 0~100")
	}

	flag, err := s.criteriaAdmin.Flag(ctx, key)
	if errors.Is(err, model.ErrNotFound) {
		return model.AdminCriterion{}, notFound("no such flag in Unleash")
	}
	if err != nil {
		return model.AdminCriterion{}, upstream("read Unleash flag", err)
	}
	before := s.describeCriterion(flag)
	if before.State == "misconfigured" {
		return model.AdminCriterion{}, &Error{Kind: KindConflict, Code: "MISCONFIGURED", Msg: before.Problem}
	}
	test, roll, _ := adr55Strategies(flag.Strategies)

	// Turning off goes first, turning on last: the flag never serves a half-applied change.
	if upd.Enabled != nil && !*upd.Enabled && flag.Enabled {
		if err := s.criteriaAdmin.SetEnabled(ctx, key, false); err != nil {
			return model.AdminCriterion{}, upstream("turn the flag off", err)
		}
	}
	if upd.TestNames != nil {
		if len(names) == 0 { // an IN constraint needs a value: keep the last names and stop the strategy
			test.Disabled = true
		} else {
			test.Disabled = false
			test.Constraints[0].Values = names
		}
		if err := s.criteriaAdmin.UpdateStrategy(ctx, key, test); err != nil {
			return model.AdminCriterion{}, upstream("update the test label strategy", err)
		}
	}
	if upd.Rollout != nil {
		roll.Disabled = false
		roll.Parameters["rollout"] = strconv.Itoa(*upd.Rollout)
		if err := s.criteriaAdmin.UpdateStrategy(ctx, key, roll); err != nil {
			return model.AdminCriterion{}, upstream("update the rollout strategy", err)
		}
	}
	if upd.Enabled != nil && *upd.Enabled && !flag.Enabled {
		if err := s.criteriaAdmin.SetEnabled(ctx, key, true); err != nil {
			return model.AdminCriterion{}, upstream("turn the flag on", err)
		}
	}

	flag, err = s.criteriaAdmin.Flag(ctx, key)
	if err != nil {
		return model.AdminCriterion{}, upstream("read Unleash flag", err)
	}
	after := s.describeCriterion(flag)
	slog.Info("recovery criterion changed", "actor", actor, "flag", key,
		"enabled", fmt.Sprintf("%v->%v", before.Enabled, after.Enabled),
		"test_names", fmt.Sprintf("%v->%v", before.TestNames, after.TestNames),
		"rollout", fmt.Sprintf("%d->%d", before.Rollout, after.Rollout))
	if events, err := s.criteriaAdmin.FlagEvents(ctx, key, flagEventsShown); err == nil {
		after.Events = events
	}
	return after, nil
}

func (s *JobService) describeCriterion(f model.UnleashFlag) model.AdminCriterion {
	c := model.AdminCriterion{Key: f.Key, Enabled: f.Enabled, State: "ok", TestNames: []string{}, Events: []model.FlagEvent{}}
	if !f.CreatedAt.IsZero() {
		created, expires := f.CreatedAt.UTC(), f.CreatedAt.UTC().Add(flagLifetime)
		c.CreatedAt, c.ExpiresAt = &created, &expires
	}
	if text, ok := s.cfg.Settings.RecoveryCriteria[f.Key]; ok {
		c.Title, c.Baseline, c.Candidate = text.Title, text.Baseline, text.Candidate
	} else {
		c.State, c.Problem = "missing_text", "Backend 설정 recovery_criteria에 화면 문구가 없습니다"
	}
	test, roll, problem := adr55Strategies(f.Strategies)
	if problem != "" {
		c.State, c.Problem = "misconfigured", problem
		return c
	}
	if !test.Disabled {
		c.TestNames = append(c.TestNames, test.Constraints[0].Values...)
	}
	if !roll.Disabled {
		c.Rollout, _ = strconv.Atoi(roll.Parameters["rollout"])
	}
	return c
}

// adr55Strategies finds the 「시험 라벨」 and 「운영 비율」 strategies and checks they are what ADR-55 says, and
// that nothing else can turn the candidate on (strategies are OR'ed).
func adr55Strategies(list []model.UnleashStrategy) (test, roll model.UnleashStrategy, problem string) {
	var tests, rolls int
	for _, st := range list {
		switch st.Title {
		case model.StrategyTestLabel:
			test, tests = st, tests+1
		case model.StrategyRollout:
			roll, rolls = st, rolls+1
		default:
			if !st.Disabled {
				return test, roll, fmt.Sprintf("ADR-55 형식이 아닌 전략 %q가 있습니다. Unleash 화면에서 정리하세요", st.Title+"/"+st.Name)
			}
		}
	}
	if tests != 1 || rolls != 1 {
		return test, roll, "「시험 라벨」 · 「운영 비율」 전략이 하나씩 있어야 합니다"
	}
	if test.Name != "flexibleRollout" || test.Parameters["rollout"] != "100" || len(test.Constraints) != 1 ||
		test.Constraints[0].ContextName != "ffTest" || test.Constraints[0].Operator != "IN" || test.Constraints[0].Inverted || len(test.Segments) > 0 {
		return test, roll, "「시험 라벨」은 100% · 조건 ffTest IN 하나여야 합니다"
	}
	pct, err := strconv.Atoi(roll.Parameters["rollout"])
	if roll.Name != "flexibleRollout" || roll.Parameters["stickiness"] != "jobId" || len(roll.Constraints) > 0 ||
		len(roll.Segments) > 0 || err != nil || pct < 0 || pct > 100 {
		return test, roll, "「운영 비율」은 stickiness jobId · 조건 없음이어야 합니다"
	}
	test.Constraints = slices.Clone(test.Constraints)
	params := make(map[string]string, len(roll.Parameters))
	for k, v := range roll.Parameters {
		params[k] = v
	}
	roll.Parameters = params
	return test, roll, ""
}

func cleanTestNames(in []string) ([]string, error) {
	out := []string{}
	for _, n := range in {
		n = strings.TrimSpace(n)
		if !validName.MatchString(n) {
			return nil, invalid(fmt.Sprintf("test name %q: 1~63자, 소문자 · 숫자 · '-'만", n))
		}
		if !slices.Contains(out, n) {
			out = append(out, n)
		}
	}
	if len(out) > maxTestNames {
		return nil, invalid(fmt.Sprintf("at most %d test names", maxTestNames))
	}
	sort.Strings(out)
	return out, nil
}
