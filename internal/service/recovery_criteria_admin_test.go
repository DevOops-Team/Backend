package service

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/DevOops-Team/Backend/internal/settings"
)

type fakeAdmin struct {
	flags map[string]model.UnleashFlag
	calls []string
}

func (f *fakeAdmin) RecoveryFlags(context.Context) ([]model.UnleashFlag, error) {
	var out []model.UnleashFlag
	for _, v := range f.flags {
		out = append(out, v)
	}
	return out, nil
}
func (f *fakeAdmin) Flag(_ context.Context, key string) (model.UnleashFlag, error) {
	v, ok := f.flags[key]
	if !ok {
		return v, model.ErrNotFound
	}
	return v, nil
}
func (f *fakeAdmin) SetEnabled(_ context.Context, key string, on bool) error {
	v := f.flags[key]
	v.Enabled = on
	f.flags[key] = v
	if on {
		f.calls = append(f.calls, "on")
	} else {
		f.calls = append(f.calls, "off")
	}
	return nil
}
func (f *fakeAdmin) UpdateStrategy(_ context.Context, key string, s model.UnleashStrategy) error {
	v := f.flags[key]
	for i := range v.Strategies {
		if v.Strategies[i].ID == s.ID {
			v.Strategies[i] = s
		}
	}
	f.flags[key] = v
	f.calls = append(f.calls, "put "+s.Title)
	return nil
}
func (f *fakeAdmin) FlagEvents(context.Context, string, int) ([]model.FlagEvent, error) {
	return []model.FlagEvent{{Type: "feature-strategy-update", By: "admin-page"}}, nil
}

func adr55Flag(enabled bool, names []string, rollout string) model.UnleashFlag {
	return model.UnleashFlag{Key: stragglerFlag, Enabled: enabled, CreatedAt: time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC),
		Strategies: []model.UnleashStrategy{
			{ID: "s1", Name: "flexibleRollout", Title: model.StrategyTestLabel, Parameters: map[string]string{"rollout": "100", "stickiness": "default"},
				Constraints: []model.UnleashConstraint{{ContextName: "ffTest", Operator: "IN", Values: names}}},
			{ID: "s2", Name: "flexibleRollout", Title: model.StrategyRollout, SortOrder: 1,
				Parameters: map[string]string{"rollout": rollout, "stickiness": "jobId"}},
		}}
}

// adminService uses the embedded settings plus a third straggler criterion "fast".
func adminService(t *testing.T, admin CriteriaAdmin) *JobService {
	cfg, err := settings.Load("")
	if err != nil {
		t.Fatal(err)
	}
	text := cfg.RecoveryCriteria[stragglerFlag]
	text.Criteria = append(slices.Clone(text.Criteria), settings.CriterionOption{Name: "fast", Label: "60초", Text: "60초 이상"})
	cfg.RecoveryCriteria = map[string]settings.CriterionText{stragglerFlag: text}
	return NewJobService(Config{Settings: cfg, UnleashUIURL: "http://172.30.0.21:30881"}, Deps{CriteriaAdmin: admin})
}

func ptr[T any](v T) *T { return &v }

func TestAdminRecoveryCriteriaLists(t *testing.T) {
	legacy := adr55Flag(true, []string{"straggler-v2"}, "10")
	legacy.Strategies[0].Disabled = true // Unleash 8 still serves it: shown as it acts
	noText := adr55Flag(false, []string{"x"}, "0")
	noText.Key = "recovery.no_text"
	admin := &fakeAdmin{flags: map[string]model.UnleashFlag{stragglerFlag: legacy, noText.Key: noText}}
	got, err := adminService(t, admin).AdminRecoveryCriteria(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "available" || got.UnleashURL == "" || len(got.Criteria) != 2 {
		t.Fatalf("got %+v", got)
	}
	c := got.Criteria[1]
	if got.Criteria[0].State != "missing_text" {
		t.Errorf("no_text state %q", got.Criteria[0].State)
	}
	if c.State != "ok" || len(c.Options) != 3 || c.Options[0].Name != "baseline" || !c.Enabled {
		t.Fatalf("straggler %+v", c)
	}
	// strategies without variants (before GPU-439) hand out candidate
	if !slices.Equal(c.Test.TestNames, []string{"straggler-v2"}) || c.Test.Rollout != 100 || !slices.Equal(c.Test.Selected, []string{"candidate"}) ||
		c.Production.Rollout != 10 || !slices.Equal(c.Production.Selected, []string{"candidate"}) {
		t.Errorf("audiences %+v %+v", c.Test, c.Production)
	}
	if c.ExpiresAt == nil || !c.ExpiresAt.Equal(time.Date(2027, 1, 27, 0, 0, 0, 0, time.UTC)) || len(c.Events) != 1 {
		t.Errorf("expiry/events %v %v", c.ExpiresAt, c.Events)
	}
}

func TestAdminRecoveryCriteriaMissingFlagAndDisabled(t *testing.T) {
	got, err := adminService(t, &fakeAdmin{flags: map[string]model.UnleashFlag{}}).AdminRecoveryCriteria(context.Background())
	if err != nil || len(got.Criteria) != 1 || got.Criteria[0].State != "missing_flag" || len(got.Criteria[0].Options) != 3 {
		t.Fatalf("got %+v %v", got, err)
	}
	cfg, _ := settings.Load("")
	off, _ := NewJobService(Config{Settings: cfg}, Deps{}).AdminRecoveryCriteria(context.Background())
	if off.Status != "disabled" {
		t.Errorf("status %q", off.Status)
	}
}

func TestApplyRecoveryCriteriaSplitsSelectedCriteriaEvenly(t *testing.T) {
	admin := &fakeAdmin{flags: map[string]model.UnleashFlag{stragglerFlag: adr55Flag(false, []string{"straggler-v2"}, "0")}}
	got, err := adminService(t, admin).ApplyRecoveryCriteria(context.Background(), "admin", model.CriteriaApply{Changes: []model.CriterionChange{{
		Key: stragglerFlag, Enabled: ptr(true),
		Test:       &model.AudienceChange{Selected: &[]string{"candidate", "fast", "baseline"}, TestNames: &[]string{"straggler-v3", "straggler-v2"}},
		Production: &model.AudienceChange{Rollout: ptr(30), Selected: &[]string{"fast"}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(admin.calls, ",") != "put 시험 라벨,put 운영 비율,on" {
		t.Errorf("calls %v (on must come last)", admin.calls)
	}
	test := admin.flags[stragglerFlag].Strategies[0]
	var weights []int
	for _, v := range test.Variants {
		weights = append(weights, v.Weight)
		if v.Stickiness != "jobId" || v.WeightType != "variable" {
			t.Errorf("variant %+v", v)
		}
	}
	if !slices.Equal(weights, []int{334, 333, 333}) || test.Parameters["stickiness"] != "jobId" ||
		!slices.Equal(test.Constraints[0].Values, []string{"straggler-v2", "straggler-v3"}) {
		t.Errorf("test strategy %+v", test)
	}
	c := got.Criteria[0]
	if !c.Enabled || !slices.Equal(c.Test.Selected, []string{"candidate", "fast", "baseline"}) || c.Production.Rollout != 30 ||
		!slices.Equal(c.Production.Selected, []string{"fast"}) {
		t.Errorf("after %+v", c)
	}
}

func TestApplyRecoveryCriteriaEmptyChoices(t *testing.T) {
	admin := &fakeAdmin{flags: map[string]model.UnleashFlag{stragglerFlag: adr55Flag(true, []string{"straggler-v2"}, "50")}}
	got, err := adminService(t, admin).ApplyRecoveryCriteria(context.Background(), "admin", model.CriteriaApply{Changes: []model.CriterionChange{{
		Key: stragglerFlag, Enabled: ptr(false),
		Test:       &model.AudienceChange{TestNames: &[]string{}},
		Production: &model.AudienceChange{Selected: &[]string{}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	if admin.calls[0] != "off" {
		t.Errorf("off must come first: %v", admin.calls)
	}
	test, roll := admin.flags[stragglerFlag].Strategies[0], admin.flags[stragglerFlag].Strategies[1]
	// never switched off (Unleash 8 serves disabled strategies); no test = a name no job can carry
	if test.Disabled || !slices.Equal(test.Constraints[0].Values, []string{"-"}) || roll.Parameters["rollout"] != "50" {
		t.Errorf("strategies %+v %+v", test, roll)
	}
	c := got.Criteria[0]
	if len(c.Test.TestNames) != 0 || !slices.Equal(c.Production.Selected, []string{"baseline"}) || c.Enabled {
		t.Errorf("after %+v", c)
	}
}

func TestApplyRecoveryCriteriaRejectsBeforeWriting(t *testing.T) {
	odd := adr55Flag(true, []string{"x"}, "0")
	odd.Strategies = append(odd.Strategies, model.UnleashStrategy{ID: "s3", Name: "default", Title: "", Disabled: true})
	odd.Key = "recovery.odd"
	cases := map[string]model.CriterionChange{
		"not recovery":    {Key: "other.flag", Enabled: ptr(true)},
		"nothing":         {Key: stragglerFlag},
		"rollout":         {Key: stragglerFlag, Production: &model.AudienceChange{Rollout: ptr(101)}},
		"unknown":         {Key: stragglerFlag, Production: &model.AudienceChange{Selected: &[]string{"nope"}}},
		"bad name":        {Key: stragglerFlag, Test: &model.AudienceChange{TestNames: &[]string{"Bad Name"}}},
		"names in prod":   {Key: stragglerFlag, Production: &model.AudienceChange{TestNames: &[]string{"a"}}},
		"no text":         {Key: "recovery.odd", Enabled: ptr(true)},
		"unknown variant": {Key: stragglerFlag, Enabled: ptr(true)},
	}
	for name, ch := range cases {
		t.Run(name, func(t *testing.T) {
			flag := adr55Flag(true, []string{"x"}, "0")
			if name == "unknown variant" {
				flag.Strategies[1].Variants = []model.UnleashVariant{{Name: "gone"}}
			}
			admin := &fakeAdmin{flags: map[string]model.UnleashFlag{stragglerFlag: flag, "recovery.odd": odd}}
			// the valid first change must not be written either
			req := model.CriteriaApply{Changes: []model.CriterionChange{{Key: stragglerFlag, Enabled: ptr(false)}, ch}}
			if ch.Key == stragglerFlag {
				req.Changes = []model.CriterionChange{ch}
			}
			if _, err := adminService(t, admin).ApplyRecoveryCriteria(context.Background(), "admin", req); err == nil {
				t.Fatal("accepted")
			}
			if len(admin.calls) != 0 {
				t.Errorf("wrote %v", admin.calls)
			}
		})
	}
	cfg, _ := settings.Load("")
	_, err := NewJobService(Config{Settings: cfg}, Deps{}).ApplyRecoveryCriteria(context.Background(), "a",
		model.CriteriaApply{Changes: []model.CriterionChange{{Key: stragglerFlag, Enabled: ptr(true)}}})
	var e *Error
	if !errors.As(err, &e) || e.Code != "FLAGS_DISABLED" {
		t.Errorf("no client: %v", err)
	}
}
