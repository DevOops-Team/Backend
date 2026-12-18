// Package model holds the request/response DTOs and domain types shared by every layer.
// It has no dependencies on the other internal packages. JSON shapes follow Confluence "서비스 API 명세":
// camelCase, except config.json keys, which stay snake_case everywhere.
package model

import (
	"encoding/json"
	"time"
)

// Phase is one generation's state derived from the JobSet and its Kueue Workload.
type Phase string

const (
	PhasePending   Phase = "Pending"   // waiting in the queue for a worker to admit it
	PhaseAdmitted  Phase = "Admitted"  // a worker reserved quota; pods are starting
	PhaseRunning   Phase = "Running"   // JobSet has active pods
	PhaseSucceeded Phase = "Succeeded" // JobSet completed
	PhaseFailed    Phase = "Failed"    // JobSet failed
)

// Status is the job state the screens show.
//
// Kafka job.lifecycle 사건(JobView)에서 정한다. 사건이 아직 없으면(Kafka 장애 · 보존 기간 7일이 지난 잡)
// 관리 클러스터의 Phase에서 계산한다 (GPU-146). REJECTED는 아직 없다.
type Status string

const (
	StatusQueued     Status = "QUEUED"
	StatusAdmitted   Status = "ADMITTED"
	StatusRunning    Status = "RUNNING"
	StatusSucceeded  Status = "SUCCEEDED"
	StatusFailed     Status = "FAILED"
	StatusRecovering Status = "RECOVERING" // job.fenced: 재배치 요청으로 세대를 내림, 다음 세대 대기
	StatusCancelled  Status = "CANCELLED"  // job.stopped · job.cancelled: 사용자 · Backend가 중지
	// 중단 요청을 받아 JobSet에 주석을 달고 지웠으나 감시기의 종료 사건(job.cancelled)이 아직 데이터 DB에 없음 (GPU-204)
	StatusStopping Status = "STOPPING"
)

// StatusRank orders a generation's statuses; a later event never moves a generation backwards.
func StatusRank(s Status) int {
	switch s {
	case StatusAdmitted:
		return 1
	case StatusRunning:
		return 2
	// STOPPING is final for the screen too: only the end event (CANCELLED, or whatever ended it first) replaces it.
	case StatusSucceeded, StatusFailed, StatusRecovering, StatusCancelled, StatusStopping:
		return 3
	}
	return 0
}

// StatusOf maps a generation's phase to the job status.
func StatusOf(p Phase) Status {
	switch p {
	case PhaseAdmitted:
		return StatusAdmitted
	case PhaseRunning:
		return StatusRunning
	case PhaseSucceeded:
		return StatusSucceeded
	case PhaseFailed:
		return StatusFailed
	}
	return StatusQueued
}

// DatasetRef names one version of a dataset. Format and ManifestSHA256 are filled on responses.
type DatasetRef struct {
	ID             string `json:"id"`
	Version        int    `json:"version"`
	Format         string `json:"format,omitempty"`
	ManifestSHA256 string `json:"manifestSha256,omitempty"`
}

// JobStatus is what the management cluster knows about a job.
type JobStatus struct {
	ID              string         `json:"id"`
	Name            string         `json:"name"`
	Model           string         `json:"model"`
	Strategy        string         `json:"strategy"`
	Finetune        string         `json:"finetune,omitempty"` // full · qlora (GPU-262); "" = before GPU-262 = full
	GPUs            int            `json:"gpus"`
	Status          Status         `json:"status"`
	Message         string         `json:"statusMessage,omitempty"` // e.g. why it is still waiting
	Generation      int            `json:"generation"`
	JobsetName      string         `json:"jobsetName"`
	Queue           string         `json:"queue"`
	Cluster         string         `json:"cluster,omitempty"` // worker MultiKueue picked
	Phase           Phase          `json:"phase"`
	Dataset         *DatasetRef    `json:"dataset,omitempty"`
	Hyperparameters map[string]any `json:"hyperparameters,omitempty"` // what the user changed
	ConfigSHA256    string         `json:"configSha256,omitempty"`
	Restarts        int64          `json:"recoveryCount"`
	CreatedAt       time.Time      `json:"createdAt"`
}

// Progress is the latest job.progress the ckpt-sidecar (rank 0) sent from train.py's progress file,
// with the last approved checkpoint (checkpoint.approved) folded in.
type Progress struct {
	Status             string    `json:"status"`
	Generation         int64     `json:"generation"`
	Step               int64     `json:"step"`
	TotalSteps         int64     `json:"totalSteps"`
	Loss               float64   `json:"loss"`
	LastCheckpointStep int64     `json:"lastCheckpointStep"`
	NodeName           string    `json:"nodeName,omitempty"`
	UpdatedAt          time.Time `json:"updatedAt"`
}

// StatusRow is one row of data.v_job_status (Data db/003_job_progress.sql, read as backend_ro): a job's
// latest generation with its progress and the last approved checkpoint. Nullable columns are pointers.
type StatusRow struct {
	JobID             string
	Generation        int
	ExpID             *string
	Cluster           *string
	State             string // PENDING · RUNNING · COMPLETED · FAILED · FENCED · STOPPED · CANCELLED
	SubmittedAt       *time.Time
	StartedAt         *time.Time // first step finished
	EndedAt           *time.Time
	RecoveryCount     int64
	ProgressStatus    *string
	Step              *int64
	TotalSteps        *int64
	Loss              *float64
	ProgressUpdatedAt *time.Time
	LastApprovedStep  *int64
	LastApprovedAt    *time.Time
	FirstSubmittedAt  *time.Time // generation 1's submission; only JobRecords.Gone fills it
}

// RunRecord is one generation of a job (data.job_runs).
type RunRecord struct {
	Generation  int
	Cluster     *string
	Queue       *string
	SubmittedAt *time.Time // null for generations the relocator resubmitted (only job.resumed)
	StartedAt   *time.Time
	EndedAt     *time.Time
	EndReason   *string // completed · failed · fenced · stopped · cancelled
}

// CheckpointRecord is one approved checkpoint (data.checkpoints).
type CheckpointRecord struct {
	Generation int
	Step       int64
	ApprovedAt time.Time
}

// ApprovedCheckpoint is one row of data.checkpoints: a checkpoint the sidecar approved. The newest one of a
// finished job is the trained model (GPU-190); earlier ones stay in S3 too and can be downloaded (GPU-369).
type ApprovedCheckpoint struct {
	Generation  int
	Step        int64
	Format      string
	WorldSize   int
	ManifestKey string // jobs/<id>/gen-NNNN/step-NNNNNNNN/manifest.json (Data checkpoint/ckpt/layout.py)
	SizeBytes   int64
	ApprovedAt  time.Time
}

// ModelFile is one file of the trained model, as the checkpoint manifest lists it.
type ModelFile struct {
	Name   string `json:"name"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

// Checkpoint is one approved checkpoint in GET /api/jobs/{id}/checkpoints (GPU-369).
type Checkpoint struct {
	Generation int       `json:"generation"`
	Step       int64     `json:"step"`
	Format     string    `json:"format"`
	WorldSize  int       `json:"worldSize"`
	SizeBytes  int64     `json:"sizeBytes"`
	ApprovedAt time.Time `json:"approvedAt"`
}

// CheckpointList is what GET /api/jobs/{id}/checkpoints returns: every approved checkpoint, in step order.
type CheckpointList struct {
	JobID       string       `json:"jobId"`
	Checkpoints []Checkpoint `json:"checkpoints"`
}

// TrainedModel is one checkpoint with its files: GET /api/jobs/{id}/model (the final checkpoint of a finished
// job) and GET /api/jobs/{id}/checkpoints/{generation}/{step} (any approved checkpoint, GPU-369).
type TrainedModel struct {
	JobID      string      `json:"jobId"`
	Generation int         `json:"generation"`
	Step       int64       `json:"step"`
	Format     string      `json:"format"`    // the strategy's checkpoint_format (settings), e.g. fsdp-dcp
	WorldSize  int         `json:"worldSize"` // GPUs that saved it
	SizeBytes  int64       `json:"sizeBytes"`
	ApprovedAt time.Time   `json:"approvedAt"`
	Files      []ModelFile `json:"files"`
}

// JobView is what the data database says about a job's latest generation (service/jobview).
type JobView struct {
	Generation int
	Status     Status // "" until a status event arrives (only progress seen)
	Message    string // why it failed or was fenced
	Cluster    string
	Progress   *Progress
	UpdatedAt  time.Time
}

// Job is the API view: queue state plus training progress (null until train.py first writes).
// Config and Images are only filled on GET /api/jobs/{id}.
type Job struct {
	JobStatus
	Progress  *Progress         `json:"progress"`
	UpdatedAt time.Time         `json:"updatedAt"`
	Config    json.RawMessage   `json:"config,omitempty"` // the final config.json
	Images    map[string]string `json:"images,omitempty"`
}

// SubmitSpec is the first part ("spec") of the multipart POST /api/jobs. The model folder and the
// training data follow as file parts. Omitted strategy and name get defaults; omitted
// hyperparameters keep the training defaults.
type SubmitSpec struct {
	Name     string `json:"name"`
	Strategy string `json:"strategy"`
	// Finetune is the training method (GPU-262): "full" (every parameter) or "qlora" (LoRA adapter on
	// 4-bit base weights, FSDP only). Omitted = training.default_finetune.
	Finetune        string         `json:"finetune,omitempty"`
	GPUs            int            `json:"gpus"`
	Hyperparameters map[string]any `json:"hyperparameters"`
	// ExpID is the experiment the job belongs to (잡 투입기, GPU-172). Optional; it goes to job.submitted
	// and the JobSet annotation devoops/exp-id so the collector links the experiment and the job.
	ExpID string `json:"exp_id,omitempty"`
	// FFTest is the failure-judgment test name (ADR-55): the JobSet label devoops/ff-test and job.submitted
	// payload ff_test. Accepted only from in-cluster callers (no X-Forwarded-For), never from the web.
	FFTest string `json:"ff_test,omitempty"`
	// Dataset submits with a fixed dataset already in S3 (datasets/<id>/v<version>/ with its manifest)
	// instead of file parts (GPU-200): the 잡 투입기 sends the same model · data · train.py for every job
	// of an experiment, so it is put there once. With it the request has no file parts.
	Dataset *SpecDataset `json:"dataset,omitempty"`
	// Upload submits files the browser already PUT straight to S3 with POST /api/uploads URLs (GPU-278):
	// the job takes the upload's id, and the request has no file parts.
	Upload *SpecUpload `json:"upload,omitempty"`
}

// SpecUpload names a POST /api/uploads upload (datasets/<id>/v1/, id = the job id it becomes).
type SpecUpload struct {
	ID string `json:"id"`
}

// SpecDataset names a fixed dataset. Its id has a '-' so it never looks like a job ID: a job's own
// upload (datasets/<job id>/) goes when the job is deleted, a fixed dataset stays.
type SpecDataset struct {
	ID      string `json:"id"`
	Version int    `json:"version"`
}

// TrainConfig is config.json. train.py rejects missing and unknown keys, so every key is always written.
// The model folder and the data files are in the dataset: /data/model and /data/data/*.jsonl in the pod.
type TrainConfig struct {
	SchemaVersion    int              `json:"schema_version"`
	Model            string           `json:"model"` // the uploaded folder's name, for people
	TrainingMode     string           `json:"training_mode"`
	CheckpointFormat string           `json:"checkpoint_format"`
	Dataset          ConfigDataset    `json:"dataset"`
	Epochs           int64            `json:"epochs"`
	MaxSteps         *int64           `json:"max_steps"`
	BatchSizePerGPU  int64            `json:"batch_size_per_gpu"`
	LearningRate     float64          `json:"learning_rate"`
	WarmupSteps      int64            `json:"warmup_steps"`
	Seed             int64            `json:"seed"`
	WorldSize        int              `json:"world_size"`
	CheckpointPolicy CheckpointPolicy `json:"checkpoint_policy"`
	Finetune         ConfigFinetune   `json:"finetune"` // schema 3 (GPU-262)
}

// ConfigFinetune is config.json finetune: the training method and, for qlora, the LoRA adapter.
type ConfigFinetune struct {
	Method string      `json:"method"`
	Lora   *ConfigLora `json:"lora"` // null for full
}

type ConfigLora struct {
	R             int      `json:"r"`
	Alpha         int      `json:"alpha"`
	Dropout       float64  `json:"dropout"`
	TargetModules []string `json:"target_modules"`
}

type ConfigDataset struct {
	URI            string `json:"uri"`
	Format         string `json:"format"`
	ManifestSHA256 string `json:"manifest_sha256"`
}

// CheckpointPolicy is how often to save (Young/Daly, design §5). train.py turns IntervalSeconds into a
// step interval after measuring WarmupMeasureSteps steps, unless EverySteps > 0 fixes the step interval
// (schema 4, GPU-298; the Young/Daly fields are still filled so 0 restores them).
type CheckpointPolicy struct {
	EverySteps           int64   `json:"every_steps"`
	IntervalSeconds      float64 `json:"interval_seconds"`
	EstimatedSaveSeconds float64 `json:"estimated_save_seconds"`
	MTBFSeconds          float64 `json:"mtbf_seconds"`
	WarmupMeasureSteps   int64   `json:"warmup_measure_steps"`
}

// CreatedJob is the response to a submission.
type CreatedJob struct {
	ID           string          `json:"id"`
	Name         string          `json:"name"`
	Status       Status          `json:"status"`
	Generation   int             `json:"generation"`
	JobsetName   string          `json:"jobsetName"`
	Queue        string          `json:"queue"`
	Config       json.RawMessage `json:"config"`
	ConfigSHA256 string          `json:"configSha256"`
	CreatedAt    time.Time       `json:"createdAt"`
}

// File is one stored file of a job: code (config.json, jobset.json, train.py) or data (manifest.json).
type File struct {
	Kind string `json:"kind"` // "code" | "data"
	Name string `json:"name"`
	Size int64  `json:"size"`
}

// FileContent is the start of one stored file; datasets can be GBs, so it may be truncated.
type FileContent struct {
	Data      []byte
	Truncated bool
	TotalSize int64
}

// FieldError says why one request field was rejected.
type FieldError struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

// ErrorResponse is the body of every error response.
type ErrorResponse struct {
	Error  string       `json:"error"`
	Code   string       `json:"code,omitempty"`
	Fields []FieldError `json:"fields,omitempty"`
}

// LossHistory is a job's loss curve for the job screen (GPU-367): a moving average, not single steps,
// because one step's loss jumps with every small batch. Points are sorted by step; a resumed
// generation's value replaces the earlier generation's at the same step.
type LossHistory struct {
	Source string      `json:"source"` // step_average · time_average · none
	Points []LossPoint `json:"points"`
}

type LossPoint struct {
	Step int64   `json:"step"`
	Loss float64 `json:"loss"`
}

const (
	// LossSourceStepAverage: train_loss_avg, the trainer's mean of the last 100 steps (Data trainer, GPU-367).
	LossSourceStepAverage = "step_average"
	// LossSourceTimeAverage: older trainer images without train_loss_avg; mean of the train_loss samples
	// scraped over the last 5 minutes (one every 15s).
	LossSourceTimeAverage = "time_average"
	// LossSourceNone: no metrics endpoint or no samples yet.
	LossSourceNone = "none"
)
