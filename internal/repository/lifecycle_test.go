package repository

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
)

func TestSubmittedEnvelopeMatchesTheCollector(t *testing.T) {
	key, body, err := submittedRecord(model.SubmittedEvent{
		JobID: "3f9a1c2e", Generation: 1, JobsetName: "job-3f9a1c2e-g0001", GPUs: 2, Strategy: "fsdp",
		Queue: "queue-light", ConfigSHA256: "abc", ImageDigest: "sha256:def",
		OccurredAt: time.Date(2026, 11, 12, 1, 2, 3, 456789000, time.FixedZone("KST", 9*3600)),
	})
	if err != nil {
		t.Fatal(err)
	}
	if key != "3f9a1c2e" {
		t.Errorf("key = %q, want the job id (one partition per job keeps order)", key)
	}
	var got map[string]any
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	// Data collector/envelope.py: event_id · schema_version · type · occurred_at 필수, 시각은 UTC Z · 밀리초
	want := map[string]any{
		"event_id": "submitted-3f9a1c2e-g0001", "schema_version": 1.0, "type": "job.submitted",
		"occurred_at": "2026-11-11T16:02:03.456Z", "source": "backend",
		"job_id": "3f9a1c2e", "generation": 1.0,
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %v, want %v", k, got[k], v)
		}
	}
	p, _ := got["payload"].(map[string]any)
	wantP := map[string]any{"jobset_name": "job-3f9a1c2e-g0001", "gpus": 2.0, "strategy": "fsdp", "queue": "queue-light",
		"config_sha256": "abc", "image_digest": "sha256:def"}
	for k, v := range wantP {
		if p[k] != v {
			t.Errorf("payload.%s = %v, want %v", k, p[k], v)
		}
	}
}

func TestLifecycleWithoutBrokersIsANoOp(t *testing.T) {
	l, err := NewLifecycle("", "job.lifecycle")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if err := l.Submitted(t.Context(), model.SubmittedEvent{JobID: "x", Generation: 1}); err != nil {
		t.Errorf("err = %v, want nil when Kafka is not configured", err)
	}
}

func TestSubmittedEnvelopeLeavesClusterOut(t *testing.T) {
	_, body, _ := submittedRecord(model.SubmittedEvent{JobID: "x", Generation: 1})
	var got map[string]any
	_ = json.Unmarshal(body, &got)
	if _, ok := got["cluster"]; ok {
		t.Error("cluster is the worker that runs the job (collector job_runs.cluster); the backend does not know it yet")
	}
}

// GPU-172: 잡 투입기가 보낸 exp_id로 collector가 job_runs.exp_id를 채워 실험과 잡을 잇는다.
func TestSubmittedPayloadCarriesTheExperimentID(t *testing.T) {
	_, body, err := submittedRecord(model.SubmittedEvent{JobID: "x", Generation: 1, ExpID: "exp-20261116-a"})
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Payload map[string]any `json:"payload"`
	}
	_ = json.Unmarshal(body, &got)
	if got.Payload["exp_id"] != "exp-20261116-a" {
		t.Errorf("payload.exp_id = %v, want exp-20261116-a", got.Payload["exp_id"])
	}
}

func TestSubmittedPayloadLeavesExperimentIDOutWhenNotGiven(t *testing.T) {
	_, body, _ := submittedRecord(model.SubmittedEvent{JobID: "x", Generation: 1})
	var got struct {
		Payload map[string]any `json:"payload"`
	}
	_ = json.Unmarshal(body, &got)
	if _, ok := got.Payload["exp_id"]; ok {
		t.Errorf("payload.exp_id = %v, want no key for a job outside an experiment", got.Payload["exp_id"])
	}
}

// GPU-271: the recovery controller takes the submitted original's hash from job.submitted, not the backend API.
func TestSubmittedPayloadCarriesTheJobsetHash(t *testing.T) {
	digest := "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
	_, body, err := submittedRecord(model.SubmittedEvent{JobID: "x", Generation: 1, JobsetSHA256: digest,
		JobsetURI: "s3://ckpt/code/x/jobset.json"})
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Payload map[string]any `json:"payload"`
	}
	_ = json.Unmarshal(body, &got)
	if got.Payload["jobset_sha256"] != digest || got.Payload["jobset_uri"] != "s3://ckpt/code/x/jobset.json" {
		t.Errorf("payload = %v, want jobset_sha256 and jobset_uri", got.Payload)
	}
	_, body, _ = submittedRecord(model.SubmittedEvent{JobID: "x", Generation: 1})
	got.Payload = nil
	_ = json.Unmarshal(body, &got)
	if _, ok := got.Payload["jobset_sha256"]; ok {
		t.Error("no hash known: leave the keys out rather than send an empty hash")
	}
}

func TestSubmittedCheckpointInterval(t *testing.T) {
	for _, interval := range []int64{100, 250, 0, -1} {
		t.Run(fmt.Sprint(interval), func(t *testing.T) {
			_, body, err := submittedRecord(model.SubmittedEvent{JobID: "x", Generation: 1, CheckpointEverySteps: interval})
			if err != nil {
				t.Fatal(err)
			}
			var got struct {
				Payload map[string]json.RawMessage `json:"payload"`
			}
			if err := json.Unmarshal(body, &got); err != nil {
				t.Fatal(err)
			}
			value, exists := got.Payload["checkpoint_every_steps"]
			if interval <= 0 {
				if exists {
					t.Fatalf("nonpositive interval must be omitted: %s", value)
				}
			} else {
				var steps int64
				if err := json.Unmarshal(value, &steps); err != nil || steps != interval {
					t.Fatalf("interval = %s, want integer %d (err %v)", value, interval, err)
				}
			}
		})
	}
}
