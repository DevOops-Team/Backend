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
	"github.com/DevOops-Team/Backend/internal/settings"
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
	maxApplyChanges   = 50
	flagEventsShown   = 5
	// noTestName keeps the IN constraint valid when no test is listed. The recovery controller and Backend send
	// only valid names (or ""), and a name cannot be "-", so it matches no job. A strategy is never switched off
	// instead: Unleash 8 still serves a disabled strategy to the SDKs as an active one.
	noTestName = "-"
)

// AdminRecoveryCriteria lists every failure-judgment flag: the flags in Unleash and the ones the settings
// describe, so a flag without screen text or a described flag missing in Unleash shows up too.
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
			c := emptyCriterion(key)
			c.Title, c.Options = text.Title, options(text)
			c.State, c.Problem = "missing_flag", "Unleash에 플래그가 없어 모든 작업이 기존 기준입니다"
			out.Criteria = append(out.Criteria, c)
		}
	}
	sort.Slice(out.Criteria, func(i, j int) bool { return out.Criteria[i].Key < out.Criteria[j].Key })
	return out, nil
}

// ApplyRecoveryCriteria is the Admin page's 「적용」: every change is checked against the current flags before
// anything is written, then each flag is changed (off first, strategies, on last) and the list is read again.
func (s *JobService) ApplyRecoveryCriteria(ctx context.Context, actor string, req model.CriteriaApply) (model.AdminRecoveryCriteria, error) {
	if s.criteriaAdmin == nil {
		return model.AdminRecoveryCriteria{}, &Error{Kind: KindConflict, Code: "FLAGS_DISABLED", Msg: "Unleash admin access is not configured"}
	}
	if len(req.Changes) == 0 || len(req.Changes) > maxApplyChanges {
		return model.AdminRecoveryCriteria{}, invalid(fmt.Sprintf("1~%d changes", maxApplyChanges))
	}
	type plan struct {
		change     model.CriterionChange
		flag       model.UnleashFlag
		before     model.AdminCriterion
		test, roll model.UnleashStrategy
	}
	plans := make([]plan, 0, len(req.Changes))
	seen := map[string]bool{}
	for _, ch := range req.Changes {
		if !strings.HasPrefix(ch.Key, criteriaKeyPrefix) {
			return model.AdminRecoveryCriteria{}, invalid(fmt.Sprintf("%q is not a recovery criterion flag", ch.Key))
		}
		if seen[ch.Key] {
			return model.AdminRecoveryCriteria{}, invalid(fmt.Sprintf("%s appears twice", ch.Key))
		}
		seen[ch.Key] = true
		text, ok := s.cfg.Settings.RecoveryCriteria[ch.Key]
		if !ok {
			return model.AdminRecoveryCriteria{}, &Error{Kind: KindConflict, Code: "MISSING_TEXT", Msg: ch.Key + ": Backend 설정 recovery_criteria에 기준이 없습니다"}
		}
		if ch.Enabled == nil && ch.Test == nil && ch.Production == nil {
			return model.AdminRecoveryCriteria{}, invalid(ch.Key + ": nothing to change")
		}
		if ch.Production != nil && ch.Production.TestNames != nil {
			return model.AdminRecoveryCriteria{}, invalid(ch.Key + ": test names belong to test")
		}
		for _, a := range []*model.AudienceChange{ch.Test, ch.Production} {
			if err := cleanAudience(ch.Key, text, a); err != nil {
				return model.AdminRecoveryCriteria{}, err
			}
		}
		flag, err := s.criteriaAdmin.Flag(ctx, ch.Key)
		if errors.Is(err, model.ErrNotFound) {
			return model.AdminRecoveryCriteria{}, notFound(ch.Key + ": no such flag in Unleash")
		}
		if err != nil {
			return model.AdminRecoveryCriteria{}, upstream("read Unleash flag", err)
		}
		before := s.describeCriterion(flag)
		if before.State == "misconfigured" {
			return model.AdminRecoveryCriteria{}, &Error{Kind: KindConflict, Code: "MISCONFIGURED", Msg: ch.Key + ": " + before.Problem}
		}
		test, roll, _ := adr55Strategies(flag.Strategies, text)
		plans = append(plans, plan{change: ch, flag: flag, before: before, test: test, roll: roll})
	}

	for _, p := range plans {
		ch, key := p.change, p.change.Key
		// Turning off goes first, turning on last: the flag never serves a half-applied change.
		if ch.Enabled != nil && !*ch.Enabled && p.flag.Enabled {
			if err := s.criteriaAdmin.SetEnabled(ctx, key, false); err != nil {
				return model.AdminRecoveryCriteria{}, upstream(key+": turn the flag off", err)
			}
		}
		if ch.Test != nil {
			if err := s.criteriaAdmin.UpdateStrategy(ctx, key, applyAudience(p.test, p.before.Test, ch.Test, true)); err != nil {
				return model.AdminRecoveryCriteria{}, upstream(key+": update the test label strategy", err)
			}
		}
		if ch.Production != nil {
			if err := s.criteriaAdmin.UpdateStrategy(ctx, key, applyAudience(p.roll, p.before.Production, ch.Production, false)); err != nil {
				return model.AdminRecoveryCriteria{}, upstream(key+": update the rollout strategy", err)
			}
		}
		if ch.Enabled != nil && *ch.Enabled && !p.flag.Enabled {
			if err := s.criteriaAdmin.SetEnabled(ctx, key, true); err != nil {
				return model.AdminRecoveryCriteria{}, upstream(key+": turn the flag on", err)
			}
		}
	}

	out, err := s.AdminRecoveryCriteria(ctx)
	if err != nil {
		return model.AdminRecoveryCriteria{}, err
	}
	for _, p := range plans {
		for _, after := range out.Criteria {
			if after.Key == p.change.Key {
				slog.Info("recovery criterion changed", "actor", actor, "flag", after.Key,
					"enabled", fmt.Sprintf("%v->%v", p.before.Enabled, after.Enabled),
					"test", fmt.Sprintf("%s->%s", audienceLog(p.before.Test), audienceLog(after.Test)),
					"production", fmt.Sprintf("%s->%s", audienceLog(p.before.Production), audienceLog(after.Production)))
			}
		}
	}
	return out, nil
}

func audienceLog(a model.Audience) string {
	if a.TestNames != nil {
		return fmt.Sprintf("%v@%d%%%v", a.Selected, a.Rollout, a.TestNames)
	}
	return fmt.Sprintf("%v@%d%%", a.Selected, a.Rollout)
}

// cleanAudience validates one audience change in place: rollout 0~100, selected criteria known to the settings
// (none = baseline only), test names valid.
func cleanAudience(key string, text settings.CriterionText, a *model.AudienceChange) error {
	if a == nil {
		return nil
	}
	if a.Rollout == nil && a.Selected == nil && a.TestNames == nil {
		return invalid(key + ": nothing to change")
	}
	if a.Rollout != nil && (*a.Rollout < 0 || *a.Rollout > 100) {
		return invalid(key + ": rollout must be 0~100")
	}
	if a.Selected != nil {
		var sel []string
		for _, n := range *a.Selected {
			if _, ok := text.Option(n); !ok {
				return invalid(fmt.Sprintf("%s: unknown criterion %q", key, n))
			}
			if !slices.Contains(sel, n) {
				sel = append(sel, n)
			}
		}
		if len(sel) == 0 {
			sel = []string{settings.CriterionBaseline}
		}
		a.Selected = &sel
	}
	if a.TestNames != nil {
		names, err := cleanTestNames(*a.TestNames)
		if err != nil {
			return err
		}
		a.TestNames = &names
	}
	return nil
}

// applyAudience returns the strategy with the change applied: the selected criteria as equal variants (1/n),
// stickiness jobId everywhere so the same job keeps its criterion.
func applyAudience(st model.UnleashStrategy, cur model.Audience, ch *model.AudienceChange, test bool) model.UnleashStrategy {
	st.Disabled = false
	st.Parameters["stickiness"] = "jobId"
	if ch.Rollout != nil {
		st.Parameters["rollout"] = strconv.Itoa(*ch.Rollout)
	}
	selected := cur.Selected
	if ch.Selected != nil {
		selected = *ch.Selected
	}
	st.Variants = equalVariants(selected)
	if test && ch.TestNames != nil {
		names := *ch.TestNames
		if len(names) == 0 {
			names = []string{noTestName}
		}
		st.Constraints[0].Values = names
	}
	return st
}

// equalVariants splits Unleash's 1000 weight units evenly; the first ones take the remainder.
func equalVariants(names []string) []model.UnleashVariant {
	out := make([]model.UnleashVariant, len(names))
	for i, n := range names {
		w := 1000 / len(names)
		if i < 1000%len(names) {
			w++
		}
		out[i] = model.UnleashVariant{Name: n, Weight: w, WeightType: "variable", Stickiness: "jobId"}
	}
	return out
}

func emptyCriterion(key string) model.AdminCriterion {
	return model.AdminCriterion{Key: key, State: "ok", Options: []model.CriterionOption{}, Events: []model.FlagEvent{},
		Test:       model.Audience{Selected: []string{}, TestNames: []string{}},
		Production: model.Audience{Selected: []string{}}}
}

func options(text settings.CriterionText) []model.CriterionOption {
	out := make([]model.CriterionOption, 0, len(text.Criteria))
	for _, o := range text.Criteria {
		out = append(out, model.CriterionOption{Name: o.Name, Label: o.Label, Text: o.Text})
	}
	return out
}

func (s *JobService) describeCriterion(f model.UnleashFlag) model.AdminCriterion {
	c := emptyCriterion(f.Key)
	c.Enabled = f.Enabled
	if !f.CreatedAt.IsZero() {
		created, expires := f.CreatedAt.UTC(), f.CreatedAt.UTC().Add(flagLifetime)
		c.CreatedAt, c.ExpiresAt = &created, &expires
	}
	text, ok := s.cfg.Settings.RecoveryCriteria[f.Key]
	if !ok {
		c.State, c.Problem = "missing_text", "Backend 설정 recovery_criteria에 기준이 없습니다"
		return c
	}
	c.Title, c.Options = text.Title, options(text)
	test, roll, problem := adr55Strategies(f.Strategies, text)
	if problem != "" {
		c.State, c.Problem = "misconfigured", problem
		return c
	}
	c.Test.Rollout, _ = strconv.Atoi(test.Parameters["rollout"])
	c.Test.Selected = selectedOf(test)
	for _, n := range test.Constraints[0].Values {
		if n != noTestName {
			c.Test.TestNames = append(c.Test.TestNames, n)
		}
	}
	c.Production.Rollout, _ = strconv.Atoi(roll.Parameters["rollout"])
	c.Production.Selected = selectedOf(roll)
	return c
}

// selectedOf reads the criteria a strategy hands out; no variants (flags before GPU-439) = candidate.
func selectedOf(st model.UnleashStrategy) []string {
	if len(st.Variants) == 0 {
		return []string{model.CriterionCandidate}
	}
	out := make([]string, 0, len(st.Variants))
	for _, v := range st.Variants {
		out = append(out, v.Name)
	}
	return out
}

// adr55Strategies finds the 「시험 라벨」 and 「운영 비율」 strategies and checks they are what ADR-55 says, that
// their variants are criteria the settings know, and that nothing else can pick a criterion (strategies are
// OR'ed, and Unleash 8 serves even a disabled strategy).
func adr55Strategies(list []model.UnleashStrategy, text settings.CriterionText) (test, roll model.UnleashStrategy, problem string) {
	var tests, rolls int
	for _, st := range list {
		switch st.Title {
		case model.StrategyTestLabel:
			test, tests = st, tests+1
		case model.StrategyRollout:
			roll, rolls = st, rolls+1
		default:
			return test, roll, fmt.Sprintf("ADR-55 형식이 아닌 전략 %q가 있습니다. Unleash 화면에서 정리하세요", st.Title+"/"+st.Name)
		}
	}
	if tests != 1 || rolls != 1 {
		return test, roll, "「시험 라벨」 · 「운영 비율」 전략이 하나씩 있어야 합니다"
	}
	for _, st := range []model.UnleashStrategy{test, roll} {
		pct, err := strconv.Atoi(st.Parameters["rollout"])
		if st.Name != "flexibleRollout" || len(st.Segments) > 0 || err != nil || pct < 0 || pct > 100 {
			return test, roll, fmt.Sprintf("「%s」은 flexibleRollout 0~100%% · 세그먼트 없음이어야 합니다", st.Title)
		}
		seen := map[string]bool{}
		for _, v := range st.Variants {
			if _, ok := text.Option(v.Name); !ok || seen[v.Name] {
				return test, roll, fmt.Sprintf("「%s」의 variant %q가 설정 recovery_criteria의 기준이 아니거나 겹칩니다", st.Title, v.Name)
			}
			seen[v.Name] = true
		}
		if len(st.Variants) == 0 {
			if _, ok := text.Option(model.CriterionCandidate); !ok {
				return test, roll, fmt.Sprintf("「%s」에 variant가 없습니다 (candidate 기준이 설정에 없음)", st.Title)
			}
		}
	}
	if len(test.Constraints) != 1 || test.Constraints[0].ContextName != "ffTest" || test.Constraints[0].Operator != "IN" ||
		test.Constraints[0].Inverted {
		return test, roll, "「시험 라벨」은 조건 ffTest IN 하나여야 합니다"
	}
	if roll.Parameters["stickiness"] != "jobId" || len(roll.Constraints) > 0 {
		return test, roll, "「운영 비율」은 stickiness jobId · 조건 없음이어야 합니다"
	}
	test.Constraints = slices.Clone(test.Constraints)
	test.Parameters, roll.Parameters = cloneParams(test.Parameters), cloneParams(roll.Parameters)
	return test, roll, ""
}

func cloneParams(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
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
