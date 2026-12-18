package service

import (
	"context"
	"errors"
	"testing"

	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/DevOops-Team/Backend/internal/settings"
)

type fakeCriteriaFlags struct {
	ok       bool
	assigned []model.CriterionAssignment
	asked    [2]string
}

func (f *fakeCriteriaFlags) Assign(jobID, testName string) ([]model.CriterionAssignment, bool) {
	f.asked = [2]string{jobID, testName}
	return f.assigned, f.ok
}

type fakeCriteriaRecords struct {
	use    *model.CriteriaUse
	status string
}

func (f fakeCriteriaRecords) LastRecoveryCriteria(context.Context, string) (*model.CriteriaUse, string) {
	return f.use, f.status
}

const stragglerFlag = "recovery.straggler_policy"

func criteriaService(t *testing.T, objs fakeObjects, flags CriteriaFlags, records CriteriaRecords) *JobService {
	cfg, err := settings.Load("")
	if err != nil {
		t.Fatal(err)
	}
	return NewJobService(Config{Settings: cfg}, Deps{Objects: objs, CriteriaFlags: flags, CriteriaRecords: records})
}

// ADR-55: the 잡 투입기's ff_test becomes the JobSet label and job.submitted payload the recovery controller reads.
func TestSubmitPutsTheFailureJudgmentTestLabelOnTheJobSet(t *testing.T) {
	manifest := fixedManifest(t, nil)
	objs := fakeObjects{fixedPrefix + "manifest.json": manifest, fixedPrefix + "code/train.py": fixedTrain}
	sched := &submitted{}
	spec := fixedSpec()
	spec.FFTest = "straggler-v2"
	if _, err := submitService(t, objs, sched).Submit(context.Background(), spec, &parts{}); err != nil {
		t.Fatal(err)
	}
	if got := sched.js.GetLabels()[model.FFTestLabel]; got != "straggler-v2" {
		t.Fatalf("JobSet label %s = %q, want straggler-v2", model.FFTestLabel, got)
	}

	flags := &fakeCriteriaFlags{ok: true, assigned: []model.CriterionAssignment{{Key: stragglerFlag, Assigned: model.CriterionCandidate}}}
	got, err := criteriaService(t, objs, flags, nil).RecoveryCriteria(context.Background(), "a1b2c3d4")
	if err != nil {
		t.Fatal(err)
	}
	if got.TestName != "straggler-v2" || flags.asked != [2]string{"a1b2c3d4", "straggler-v2"} {
		t.Errorf("test name %q, Unleash asked with %v; want the label from the submitted jobset.json", got.TestName, flags.asked)
	}
}

func TestSubmitRejectsAnInvalidTestName(t *testing.T) {
	spec := fixedSpec()
	spec.FFTest = "Straggler V2"
	_, err := submitService(t, fakeObjects{}, &submitted{}).Submit(context.Background(), spec, &parts{})
	var se *Error
	if !errors.As(err, &se) || se.Kind != KindInvalid {
		t.Fatalf("err = %v, want invalid ff_test", err)
	}
}

func TestRecoveryCriteria(t *testing.T) {
	objs := fakeObjects{"code/j1/jobset.json": `{"metadata":{"labels":{"devoops/job-id":"j1"}}}`}
	ctx := context.Background()

	t.Run("flags from Unleash with the screen texts", func(t *testing.T) {
		flags := &fakeCriteriaFlags{ok: true, assigned: []model.CriterionAssignment{{Key: stragglerFlag, Assigned: model.CriterionCandidate}}}
		used := &model.CriteriaUse{RecoveryID: "e1", Criteria: map[string]string{stragglerFlag: model.CriterionBaseline}}
		got, err := criteriaService(t, objs, flags, fakeCriteriaRecords{used, "available"}).RecoveryCriteria(ctx, "j1")
		if err != nil {
			t.Fatal(err)
		}
		if got.FlagStatus != "available" || len(got.Flags) != 1 || got.Flags[0].Assigned != model.CriterionCandidate ||
			got.Flags[0].Title == "" || got.Flags[0].Candidate == "" {
			t.Errorf("flags = %s %+v", got.FlagStatus, got.Flags)
		}
		if got.TestName != "" || got.LastRecoveryStatus != "available" || got.LastRecovery.Criteria[stragglerFlag] != model.CriterionBaseline {
			t.Errorf("test %q last %s %+v", got.TestName, got.LastRecoveryStatus, got.LastRecovery)
		}
	})
	t.Run("Unleash not answering means every configured criterion is baseline", func(t *testing.T) {
		got, _ := criteriaService(t, objs, &fakeCriteriaFlags{}, nil).RecoveryCriteria(ctx, "j1")
		if got.FlagStatus != "unavailable" || len(got.Flags) != 1 || got.Flags[0].Key != stragglerFlag ||
			got.Flags[0].Assigned != model.CriterionBaseline {
			t.Errorf("flags = %s %+v", got.FlagStatus, got.Flags)
		}
		if got.LastRecoveryStatus != "unavailable" {
			t.Errorf("last recovery status = %s without a recovery table reader", got.LastRecoveryStatus)
		}
	})
	t.Run("no Unleash configured", func(t *testing.T) {
		got, _ := criteriaService(t, objs, nil, nil).RecoveryCriteria(ctx, "j1")
		if got.FlagStatus != "disabled" || got.Flags[0].Assigned != model.CriterionBaseline {
			t.Errorf("flags = %s %+v", got.FlagStatus, got.Flags)
		}
	})
	t.Run("unknown and invalid jobs", func(t *testing.T) {
		var se *Error
		if _, err := criteriaService(t, objs, nil, nil).RecoveryCriteria(ctx, "nope"); !errors.As(err, &se) || se.Kind != KindNotFound {
			t.Errorf("unknown job err = %v", err)
		}
		if _, err := criteriaService(t, objs, nil, nil).RecoveryCriteria(ctx, "../x"); !errors.As(err, &se) || se.Kind != KindInvalid {
			t.Errorf("invalid id err = %v", err)
		}
	})
}
