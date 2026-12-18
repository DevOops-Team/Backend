package service

import (
	"context"
	"errors"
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

func adminService(t *testing.T, admin CriteriaAdmin) *JobService {
	cfg, err := settings.Load("")
	if err != nil {
		t.Fatal(err)
	}
	return NewJobService(Config{Settings: cfg, UnleashUIURL: "http://172.30.0.21:30881"}, Deps{CriteriaAdmin: admin})
}

func TestAdminRecoveryCriteriaLists(t *testing.T) {
	admin := &fakeAdmin{flags: map[string]model.UnleashFlag{
		stragglerFlag:      adr55Flag(true, []string{"straggler-v2"}, "10"),
		"recovery.no_text": adr55Flag(false, []string{"x"}, "0"),
	}}
	admin.flags["recovery.no_text"] = func() model.UnleashFlag { f := admin.flags["recovery.no_text"]; f.Key = "recovery.no_text"; return f }()
	got, err := adminService(t, admin).AdminRecoveryCriteria(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "available" || got.UnleashURL == "" || len(got.Criteria) != 2 {
		t.Fatalf("got %+v", got)
	}
	c := got.Criteria[1] // sorted: recovery.no_text, recovery.straggler_policy
	if c.Key != stragglerFlag || c.State != "ok" || !c.Enabled || c.Rollout != 10 || len(c.TestNames) != 1 || c.Title == "" ||
		c.ExpiresAt.Sub(*c.CreatedAt) != 40*24*time.Hour || len(c.Events) != 1 {
		t.Errorf("straggler = %+v", c)
	}
	if got.Criteria[0].State != "missing_text" {
		t.Errorf("a flag without settings text = %s", got.Criteria[0].State)
	}

	empty := adminService(t, &fakeAdmin{flags: map[string]model.UnleashFlag{}})
	got, _ = empty.AdminRecoveryCriteria(t.Context())
	if len(got.Criteria) != 1 || got.Criteria[0].State != "missing_flag" {
		t.Errorf("a described criterion without a flag = %+v", got.Criteria)
	}
	got, _ = adminService(t, nil).AdminRecoveryCriteria(t.Context())
	if got.Status != "disabled" || got.Criteria == nil {
		t.Errorf("no admin client = %+v", got)
	}
}

func TestUpdateRecoveryCriterion(t *testing.T) {
	ptr := func(v int) *int { return &v }
	on, off := true, false
	names := func(v ...string) *[]string { return &v }

	t.Run("turn on with new test names and a rollout: strategies first, switch last", func(t *testing.T) {
		admin := &fakeAdmin{flags: map[string]model.UnleashFlag{stragglerFlag: adr55Flag(false, []string{"straggler-v2"}, "0")}}
		got, err := adminService(t, admin).UpdateRecoveryCriterion(t.Context(), stragglerFlag, "op",
			model.CriterionUpdate{Enabled: &on, TestNames: names(" straggler-v3", "straggler-v2", "straggler-v3"), Rollout: ptr(30)})
		if err != nil {
			t.Fatal(err)
		}
		if strings.Join(admin.calls, ",") != "put 시험 라벨,put 운영 비율,on" {
			t.Errorf("calls = %v", admin.calls)
		}
		if !got.Enabled || got.Rollout != 30 || strings.Join(got.TestNames, ",") != "straggler-v2,straggler-v3" {
			t.Errorf("after = %+v", got)
		}
	})
	t.Run("turn off goes first", func(t *testing.T) {
		admin := &fakeAdmin{flags: map[string]model.UnleashFlag{stragglerFlag: adr55Flag(true, []string{"a"}, "50")}}
		if _, err := adminService(t, admin).UpdateRecoveryCriterion(t.Context(), stragglerFlag, "op",
			model.CriterionUpdate{Enabled: &off, Rollout: ptr(0)}); err != nil {
			t.Fatal(err)
		}
		if strings.Join(admin.calls, ",") != "off,put 운영 비율" {
			t.Errorf("calls = %v", admin.calls)
		}
	})
	t.Run("no test names stops the label strategy and keeps the last names", func(t *testing.T) {
		admin := &fakeAdmin{flags: map[string]model.UnleashFlag{stragglerFlag: adr55Flag(true, []string{"a"}, "0")}}
		got, err := adminService(t, admin).UpdateRecoveryCriterion(t.Context(), stragglerFlag, "op", model.CriterionUpdate{TestNames: names()})
		if err != nil {
			t.Fatal(err)
		}
		st := admin.flags[stragglerFlag].Strategies[0]
		if !st.Disabled || st.Constraints[0].Values[0] != "a" || len(got.TestNames) != 0 {
			t.Errorf("label strategy %+v, test names %v", st, got.TestNames)
		}
	})
	t.Run("rejects", func(t *testing.T) {
		bad := adr55Flag(true, []string{"a"}, "0")
		bad.Strategies = append(bad.Strategies, model.UnleashStrategy{ID: "s3", Name: "default", Title: "전부"})
		admin := &fakeAdmin{flags: map[string]model.UnleashFlag{stragglerFlag: adr55Flag(true, []string{"a"}, "0"), "recovery.bad": bad}}
		svc := adminService(t, admin)
		for name, c := range map[string]struct {
			key  string
			upd  model.CriterionUpdate
			kind Kind
		}{
			"nothing":        {stragglerFlag, model.CriterionUpdate{}, KindInvalid},
			"rollout 101":    {stragglerFlag, model.CriterionUpdate{Rollout: ptr(101)}, KindInvalid},
			"bad test name":  {stragglerFlag, model.CriterionUpdate{TestNames: names("Bad Name")}, KindInvalid},
			"other flag":     {"payments.x", model.CriterionUpdate{Enabled: &on}, KindInvalid},
			"unknown flag":   {"recovery.gone", model.CriterionUpdate{Enabled: &on}, KindNotFound},
			"extra strategy": {"recovery.bad", model.CriterionUpdate{Rollout: ptr(10)}, KindConflict},
		} {
			_, err := svc.UpdateRecoveryCriterion(t.Context(), c.key, "op", c.upd)
			var se *Error
			if !errors.As(err, &se) || se.Kind != c.kind {
				t.Errorf("%s: err = %v, want kind %v", name, err, c.kind)
			}
		}
		if len(admin.calls) != 0 {
			t.Errorf("rejected updates changed Unleash: %v", admin.calls)
		}
		if _, err := adminService(t, nil).UpdateRecoveryCriterion(t.Context(), stragglerFlag, "op", model.CriterionUpdate{Enabled: &on}); err == nil {
			t.Error("no admin client must refuse")
		}
	})
}
