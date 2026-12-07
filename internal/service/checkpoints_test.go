package service

import (
	"testing"

	"github.com/DevOops-Team/Backend/internal/model"
)

// GPU-369: every approved checkpoint can be listed and downloaded, also while the job trains.

const midPrefix = "jobs/0cb3b0c3/gen-0001/step-00000300/"

// twoCheckpoints has step 300 of generation 1 and step 694 of generation 2, in the repository's step order.
func twoCheckpoints() fakeRecords {
	return fakeRecords{all: []model.ApprovedCheckpoint{
		{Generation: 1, Step: 300, Format: "fsdp-dcp", WorldSize: 2, ManifestKey: midPrefix + "manifest.json", SizeBytes: 9, ApprovedAt: t0},
		{Generation: 2, Step: 694, Format: "fsdp-dcp", WorldSize: 2, ManifestKey: modelPrefix + "manifest.json", SizeBytes: 10, ApprovedAt: t0},
	}}
}

func midBucket() fakeObjects {
	b := bucket()
	b[midPrefix+"manifest.json"] = `{"files":[{"name":"__0_0.distcp","size_bytes":5,"sha256":"cc"}]}`
	b[midPrefix+"__0_0.distcp"] = "mid00"
	return b
}

func TestCheckpointsListsEveryApprovedCheckpointWhileTraining(t *testing.T) {
	got, err := modelService(model.StatusRunning, twoCheckpoints(), midBucket()).Checkpoints(t.Context(), modelJob)
	if err != nil {
		t.Fatal(err)
	}
	want := []model.Checkpoint{
		{Generation: 1, Step: 300, Format: "fsdp-dcp", WorldSize: 2, SizeBytes: 9, ApprovedAt: t0},
		{Generation: 2, Step: 694, Format: "fsdp-dcp", WorldSize: 2, SizeBytes: 10, ApprovedAt: t0},
	}
	if got.JobID != modelJob || len(got.Checkpoints) != 2 || got.Checkpoints[0] != want[0] || got.Checkpoints[1] != want[1] {
		t.Errorf("checkpoints = %+v", got)
	}
}

func TestCheckpointsIsAnEmptyListBeforeTheFirstApproval(t *testing.T) {
	got, err := modelService(model.StatusRunning, fakeRecords{}, fakeObjects{}).Checkpoints(t.Context(), modelJob)
	if err != nil || got.Checkpoints == nil || len(got.Checkpoints) != 0 {
		t.Errorf("checkpoints = %+v, %v; want an empty list", got, err)
	}
}

func TestCheckpointsOfAnUnknownJob(t *testing.T) {
	s := modelService(model.StatusRunning, twoCheckpoints(), midBucket())
	if _, err := s.Checkpoints(t.Context(), "ffffffff"); kindOf(err) != KindNotFound {
		t.Errorf("unknown job: err = %v, want not found", err)
	}
	if _, err := s.Checkpoints(t.Context(), "../x"); kindOf(err) != KindInvalid {
		t.Errorf("bad id: err = %v, want invalid", err)
	}
}

func TestCheckpointReadsTheManifestOfTheChosenStep(t *testing.T) {
	got, err := modelService(model.StatusRunning, twoCheckpoints(), midBucket()).Checkpoint(t.Context(), modelJob, 1, 300)
	if err != nil {
		t.Fatal(err)
	}
	if got.Generation != 1 || got.Step != 300 || got.SizeBytes != 9 || len(got.Files) != 1 ||
		got.Files[0] != (model.ModelFile{Name: "__0_0.distcp", Size: 5, SHA256: "cc"}) {
		t.Errorf("checkpoint = %+v", got)
	}
}

func TestCheckpointNotFoundAndInvalid(t *testing.T) {
	s := modelService(model.StatusRunning, twoCheckpoints(), midBucket())
	for _, c := range []struct {
		gen  int
		step int64
		kind Kind
	}{{2, 300, KindNotFound}, {1, 301, KindNotFound}, {0, 300, KindInvalid}, {1, -1, KindInvalid}} {
		if _, err := s.Checkpoint(t.Context(), modelJob, c.gen, c.step); kindOf(err) != c.kind {
			t.Errorf("generation %d step %d: err = %v, want kind %d", c.gen, c.step, err, c.kind)
		}
	}
	gone := modelService(model.StatusRunning, twoCheckpoints(), bucket()) // step 300's manifest is missing
	if _, err := gone.Checkpoint(t.Context(), modelJob, 1, 300); kindOf(err) != KindNotFound {
		t.Errorf("manifest absent: err = %v, want not found", err)
	}
}

func TestCheckpointFileURLSignsOnlyFilesOfThatCheckpoint(t *testing.T) {
	s := modelService(model.StatusRunning, twoCheckpoints(), midBucket())
	url, err := s.CheckpointFileURL(t.Context(), modelJob, 1, 300, "__0_0.distcp")
	if err != nil {
		t.Fatal(err)
	}
	if want := "https://s3.example/" + midPrefix + "__0_0.distcp?filename=__0_0.distcp&ttl=15m0s"; url != want {
		t.Errorf("url = %q, want %q", url, want)
	}
	// .metadata is in step 694's manifest, not in step 300's.
	for _, name := range []string{".metadata", "manifest.json", "../manifest.json"} {
		if _, err := s.CheckpointFileURL(t.Context(), modelJob, 1, 300, name); kindOf(err) != KindNotFound && kindOf(err) != KindInvalid {
			t.Errorf("%s: err = %v, want not found or invalid", name, err)
		}
	}
}

// A row whose manifest key points into another job is never followed.
func TestCheckpointRejectsAManifestOutsideTheJob(t *testing.T) {
	rec := twoCheckpoints()
	rec.all[0].ManifestKey = "jobs/other/gen-0001/step-00000300/manifest.json"
	if _, err := modelService(model.StatusRunning, rec, midBucket()).Checkpoint(t.Context(), modelJob, 1, 300); kindOf(err) != KindUpstream {
		t.Errorf("err = %v, want upstream", err)
	}
}
