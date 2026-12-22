package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/DevOops-Team/Backend/internal/settings"
)

var t0 = time.Date(2026, 11, 16, 1, 0, 0, 0, time.UTC)

type fakeScheduler struct{ statuses []model.JobStatus }

func (f fakeScheduler) Submit(_ context.Context, js *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	js = js.DeepCopy()
	js.SetUID("test-uid")
	return js, nil
}
func (f fakeScheduler) List(context.Context) ([]model.JobStatus, error) { return f.statuses, nil }
func (f fakeScheduler) Delete(context.Context, string) error            { return nil }
func (f fakeScheduler) Stop(context.Context, string, int, time.Time) ([]string, error) {
	return nil, nil
}

type fakeRecords struct {
	rows  []model.StatusRow
	runs  []model.RunRecord
	ckpts []model.CheckpointRecord
	final *model.ApprovedCheckpoint
	all   []model.ApprovedCheckpoint // data.checkpoints rows for Checkpoints · Checkpoint (GPU-369)
	gone  []model.StatusRow
	err   error
}

func (f fakeRecords) Gone(context.Context, []string) ([]model.StatusRow, error) { return f.gone, f.err }

func (f fakeRecords) Timeline(context.Context, string) ([]model.TimelineEntry, error) {
	return nil, f.err
}

func (f fakeRecords) Statuses(context.Context, []string) ([]model.StatusRow, error) {
	return f.rows, f.err
}
func (f fakeRecords) History(context.Context, string) ([]model.RunRecord, []model.CheckpointRecord, error) {
	return f.runs, f.ckpts, f.err
}
func (f fakeRecords) FinalCheckpoint(context.Context, string) (*model.ApprovedCheckpoint, error) {
	return f.final, f.err
}
func (f fakeRecords) Checkpoints(context.Context, string) ([]model.ApprovedCheckpoint, error) {
	return f.all, f.err
}
func (f fakeRecords) Checkpoint(_ context.Context, _ string, gen int, step int64) (*model.ApprovedCheckpoint, error) {
	for _, c := range f.all {
		if c.Generation == gen && c.Step == step {
			return &c, f.err
		}
	}
	return nil, f.err
}

type fakeEvents struct{ events []model.JobEvent }

func (f fakeEvents) List(context.Context, string) ([]model.JobEvent, error) { return f.events, nil }

func service(sched Scheduler, rec JobRecords, ev EventReader) *JobService {
	return NewJobService(Config{}, Deps{Scheduler: sched, Records: rec, Events: ev})
}

func step(v int64) *int64 { return &v }

func TestDefaultGPUOptionsCanBeSubmittedForBothStrategies(t *testing.T) {
	cfg, err := settings.Load("")
	if err != nil {
		t.Fatal(err)
	}
	s := NewJobService(Config{Settings: cfg}, Deps{})
	options := s.Options()
	for _, strategy := range options.Strategies {
		for _, count := range []int{1, 2, 3, 4} {
			if _, _, _, err := s.validate(model.SubmitSpec{Strategy: strategy.Name, GPUs: count}); err != nil {
				t.Errorf("validate strategy %s with %d GPUs: %v", strategy.Name, count, err)
			}
		}
	}
}

// GPU-160: the screen reads namedDatasets and sends spec.dataset {id, version} with no file parts.
func TestOptionsListNamedDatasetsAndTheyPassValidation(t *testing.T) {
	cfg, err := settings.Load("")
	if err != nil {
		t.Fatal(err)
	}
	s := NewJobService(Config{Settings: cfg}, Deps{})
	named := s.Options().NamedDatasets
	if len(named) != 3 || named[0] != (model.NamedDataset{Name: "devoops", ID: "qwen25-14b-wikitext103", Version: 1}) {
		t.Fatalf("namedDatasets = %+v, want devoops → qwen25-14b-wikitext103 v1", named)
	}
	// 시연 영상용 yolo-demo는 같은 데이터셋 ID의 v4(데모 train.py)를, yolo는 v3를 그대로 쓴다 (GPU-444)
	want := map[string]model.NamedDataset{
		"yolo":      {Name: "yolo", ID: "yolo26n-visdrone", Version: 3},
		"yolo-demo": {Name: "yolo-demo", ID: "yolo26n-visdrone", Version: 4},
	}
	for _, d := range named[1:] {
		if want[d.Name] != d {
			t.Errorf("named dataset %+v, want %+v", d, want[d.Name])
		}
	}
	spec := model.SubmitSpec{Name: named[0].Name, Strategy: "fsdp", Finetune: "qlora", GPUs: 2,
		Dataset: &model.SpecDataset{ID: named[0].ID, Version: named[0].Version}}
	if _, _, _, err := s.validate(spec); err != nil {
		t.Errorf("validate %+v: %v", spec, err)
	}
}

func TestListShowsTheDatabaseStatusAndProgress(t *testing.T) {
	sched := fakeScheduler{[]model.JobStatus{{ID: "0cb3b0c3", Generation: 1, Status: model.StatusAdmitted, CreatedAt: t0}}}
	started := t0.Add(time.Minute)
	cluster := "eks-a"
	rec := fakeRecords{rows: []model.StatusRow{{JobID: "0cb3b0c3", Generation: 1, State: "RUNNING", Cluster: &cluster,
		SubmittedAt: &t0, StartedAt: &started, Step: step(19), TotalSteps: step(208)}}}

	jobs, err := service(sched, rec, fakeEvents{}).List(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	j := jobs[0]
	if j.Status != model.StatusRunning || j.Cluster != "eks-a" || j.Progress == nil || j.Progress.Step != 19 {
		t.Errorf("job = %+v progress %+v", j, j.Progress)
	}
}

// The database is only the progress source: when it is down the jobs still come from the cluster.
func TestListKeepsTheClusterStatusWhenTheDatabaseFails(t *testing.T) {
	sched := fakeScheduler{[]model.JobStatus{{ID: "0cb3b0c3", Generation: 1, Status: model.StatusAdmitted, CreatedAt: t0}}}
	jobs, err := service(sched, fakeRecords{err: errors.New("connection refused")}, fakeEvents{}).List(t.Context())
	if err != nil {
		t.Fatalf("err = %v, want the cluster's jobs", err)
	}
	if len(jobs) != 1 || jobs[0].Status != model.StatusAdmitted || jobs[0].Progress != nil {
		t.Errorf("jobs = %+v", jobs)
	}
}

func TestEventsMergesDatabaseHistoryWithClusterStepsWithoutDuplicates(t *testing.T) {
	ckpt := t0.Add(5 * time.Minute)
	cluster := "eks-a"
	rec := fakeRecords{
		runs:  []model.RunRecord{{Generation: 1, Cluster: &cluster, SubmittedAt: &t0}},
		ckpts: []model.CheckpointRecord{{Generation: 1, Step: 694, ApprovedAt: ckpt}},
	}
	// The backend's own submission entry has the same key as the database row; a Kueue step sits between.
	ev := fakeEvents{[]model.JobEvent{
		{JobID: "0cb3b0c3", Key: "2026-11-16T01:00:00.000Z#onprem#submitted", Time: t0, Reason: "Submitted"},
		{JobID: "0cb3b0c3", Key: "2026-11-16T01:00:02.000Z#onprem#k1", Time: t0.Add(2 * time.Second), Reason: "QuotaReserved"},
	}}

	got, err := service(fakeScheduler{}, rec, ev).Events(t.Context(), "0cb3b0c3")
	if err != nil {
		t.Fatal(err)
	}
	var reasons []string
	for _, e := range got {
		reasons = append(reasons, e.Reason)
	}
	want := []string{"Submitted", "QuotaReserved", "CheckpointApproved"}
	if len(reasons) != len(want) {
		t.Fatalf("reasons = %v, want %v", reasons, want)
	}
	for i := range want {
		if reasons[i] != want[i] {
			t.Fatalf("reasons = %v, want %v (oldest first, one submission)", reasons, want)
		}
	}
}

func TestEventsStillShowsClusterStepsWhenTheDatabaseFails(t *testing.T) {
	ev := fakeEvents{[]model.JobEvent{{JobID: "0cb3b0c3", Key: "2026-11-16T01:00:02.000Z#onprem#k1", Reason: "QuotaReserved"}}}
	got, err := service(fakeScheduler{}, fakeRecords{err: errors.New("down")}, ev).Events(t.Context(), "0cb3b0c3")
	if err != nil || len(got) != 1 {
		t.Errorf("events = %+v err %v", got, err)
	}
}

func TestYoloPresetUsesDetectionDefaultsAndRejectsUnsupportedMethods(t *testing.T) {
	cfg, err := settings.Load("")
	if err != nil {
		t.Fatal(err)
	}
	s := NewJobService(Config{Settings: cfg}, Deps{})
	found := false
	for _, d := range s.Options().NamedDatasets {
		if d.Name == "yolo" && d.ID == "yolo26n-visdrone" && d.Version == 3 {
			found = true
		}
	}
	if !found {
		t.Fatal("yolo S3 preset is missing")
	}
	base := model.SubmitSpec{Name: "yolo", GPUs: 1, Dataset: &model.SpecDataset{ID: "yolo26n-visdrone", Version: 1}}
	st, method, hp, err := s.validate(base)
	if err != nil {
		t.Fatal(err)
	}
	if st != "ddp" || method != "full" || hp.LearningRate != 0.01 || hp.Epochs != 100 || hp.BatchSizePerGPU != 8 || hp.WarmupSteps != 2400 {
		t.Fatalf("wrong detection defaults: %s %s %+v", st, method, hp)
	}
	for _, strategy := range []string{"fsdp"} {
		bad := base
		bad.Strategy = strategy
		if _, _, _, err := s.validate(bad); err == nil {
			t.Fatal("accepted FSDP for YOLO")
		}
	}
	bad := base
	bad.Finetune = "qlora"
	if _, _, _, err := s.validate(bad); err == nil {
		t.Fatal("accepted QLoRA for YOLO")
	}
}

func (f fakeRecords) Incidents(context.Context, model.IncidentQuery) ([]model.IncidentEvent, error) {
	return nil, f.err
}
