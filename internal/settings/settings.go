// Package settings holds the static deployment values behind the JobSet template, the training
// options the screen offers and the checkpoint interval inputs (Confluence "JobSet 생성" §2,
// docs/superpowers/specs/2026-11-11-file-upload-submit-design.md). BACKEND_SETTINGS points at a
// file; without it the embedded default.json is used.
package settings

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
)

// datasetName is the job name and fixed dataset id rule (service validName): DNS label.
var datasetName = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

//go:embed default.json
var defaultSettings []byte

type Settings struct {
	ServiceAccount  string              `json:"service_account"` // EKS training/trainer: Pod Identity → trainer role
	Queues          map[string]Queue    `json:"queues"`
	PriorityClasses PriorityClasses     `json:"priority_classes"`
	Images          Images              `json:"images"`
	Pod             Pod                 `json:"pod"`
	Strategies      map[string]Strategy `json:"strategies"`
	// FinetuneMethods are the training methods a submission may pick (GPU-262): full trains every
	// parameter, qlora a LoRA adapter on 4-bit base weights. train.py reads it from config.json finetune.
	FinetuneMethods map[string]FinetuneMethod `json:"finetune_methods"`
	Training        Training                  `json:"training"`
	Checkpoint      Checkpoint                `json:"checkpoint"`
	Limits          Limits                    `json:"limits"`
	// NamedDatasets map a training name to a fixed dataset already in S3 (GPU-160): typing that name on the
	// submit screen skips the model · data · train.py steps and submits with spec.dataset, for models too
	// big to upload from the browser (Qwen2.5-14B ≈ 29.5GB > limits.max_model_bytes).
	NamedDatasets map[string]NamedDataset `json:"named_datasets,omitempty"`
	// RecoveryCriteria are the screen texts for the recovery controller's failure-judgment flags (ADR-55),
	// keyed by Unleash flag key. Unleash's client API carries no description, so a new criterion adds its
	// line here together with the recovery controller setting of the same name (GPU-439).
	RecoveryCriteria map[string]CriterionText `json:"recovery_criteria,omitempty"`
}

// CriterionText is one flag: what is judged and its criteria in screen order (if / else if / else).
// Each criterion name is an Unleash variant name; "baseline" is the current criterion and the answer whenever
// the flag picks nothing else.
type CriterionText struct {
	Title    string            `json:"title"`
	Criteria []CriterionOption `json:"criteria"`
}

// CriterionOption is one criterion: label is the short box text, text the full rule in one line.
type CriterionOption struct {
	Name  string `json:"name"`
	Label string `json:"label"`
	Text  string `json:"text"`
}

// CriterionBaseline is the criterion every flag falls back to (ADR-55).
const CriterionBaseline = "baseline"

var criterionName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}$`)

// Option finds a criterion by name.
func (t CriterionText) Option(name string) (CriterionOption, bool) {
	for _, o := range t.Criteria {
		if o.Name == name {
			return o, true
		}
	}
	return CriterionOption{}, false
}

// NamedDataset is datasets/<id>/v<version>/ (manifest.json · model/ · data/ · code/train.py, GPU-200).
type NamedDataset struct {
	ID      string `json:"id"`
	Version int    `json:"version"`
}

type Queue struct {
	Name string `json:"name"`
	GPUs []int  `json:"gpus"`
}

// PriorityClasses empty = no label: Kueue rejects a WorkloadPriorityClass that does not exist.
type PriorityClasses struct {
	Training string `json:"training"`
}

// Images: Trainer (training environment, Data repo trainer/; train.py is uploaded per job) and
// Checkpoint (ckpt-init · ckpt-sidecar, Data repo checkpoint/) normally come from the TRAINER_IMAGE · CHECKPOINT_IMAGE env (WithImages),
// so the deploy bot can pin their digests without a backend build.
type Images struct {
	Trainer    string `json:"trainer,omitempty"`
	Checkpoint string `json:"checkpoint,omitempty"` // ckpt-init · ckpt-sidecar
}

type Pod struct {
	CPURequest              string `json:"cpu_request"`
	MemoryRequest           string `json:"memory_request"`
	MemoryLimit             string `json:"memory_limit"`
	ShmSize                 string `json:"shm_size"`
	DataSize                string `json:"data_size"` // /data emptyDir: model + data the init downloads
	CkptSize                string `json:"ckpt_size"` // /ckpt emptyDir
	TerminationGraceSeconds int64  `json:"termination_grace_seconds"`
	MasterPort              int64  `json:"master_port"`
	RunAsUser               int64  `json:"run_as_user"` // ckpt-agent image runs as 1000; trainer shares /ckpt with it
}

type Strategy struct {
	CheckpointFormat string `json:"checkpoint_format"`
	MinGPUs          int    `json:"min_gpus"`
}

// FinetuneMethod is one training method. Strategies are the distributed strategies it runs with
// (QLoRA: FSDP only, the trainer's FSDP-QLoRA path). Lora is set for qlora only.
type FinetuneMethod struct {
	Strategies []string `json:"strategies"`
	Lora       *Lora    `json:"lora,omitempty"`
}

// Lora is the adapter written into config.json finetune.lora (peft LoraConfig).
type Lora struct {
	R             int      `json:"r"`
	Alpha         int      `json:"alpha"`
	Dropout       float64  `json:"dropout"`
	TargetModules []string `json:"target_modules"`
}

// FinetuneNames are the methods the trainer harness knows (Data trainer/devoops_ckpt.py FINETUNE_METHODS).
var FinetuneNames = []string{"full", "qlora"}

// Training is what a submission may choose. Any Hugging Face model folder is accepted, so there are
// no per-model profiles: one set of defaults and ranges for every model.
type Training struct {
	DatasetFormat   string           `json:"dataset_format"`
	DefaultStrategy string           `json:"default_strategy"`
	DefaultFinetune string           `json:"default_finetune"`
	GPUs            GPURange         `json:"gpus"`
	Defaults        Defaults         `json:"defaults"`
	Hyperparameters []Hyperparameter `json:"hyperparameters"`
}

// GPURange: Options are the counts the service offers. Max is what the current GPU quota allows,
// so raising the quota only means raising Max.
type GPURange struct {
	Min     int   `json:"min"`
	Max     int   `json:"max"`
	Default int   `json:"default"`
	Options []int `json:"options"`
}

// Defaults has every config.json training key a request may change.
type Defaults struct {
	Epochs          int64   `json:"epochs"`
	MaxSteps        *int64  `json:"max_steps"`
	BatchSizePerGPU int64   `json:"batch_size_per_gpu"`
	LearningRate    float64 `json:"learning_rate"`
	WarmupSteps     int64   `json:"warmup_steps"`
	Seed            int64   `json:"seed"`
}

type Hyperparameter struct {
	Key          string   `json:"key"`
	Level        string   `json:"level"`
	Type         string   `json:"type"` // integer | number
	Nullable     bool     `json:"nullable,omitempty"`
	Min          *float64 `json:"min,omitempty"`
	ExclusiveMin *float64 `json:"exclusive_min,omitempty"`
	Max          *float64 `json:"max,omitempty"`
}

// Checkpoint holds the Young/Daly inputs (design §5). The backend turns them into a time interval;
// train.py turns the interval into a step interval once it has measured its step time.
//
// EverySteps > 0 overrides that with a fixed step interval (GPU-298: save every 100 steps for recovery
// tests). The Young/Daly inputs stay and are still computed into config.json; set every_steps to 0 to
// go back to the computed interval.
type Checkpoint struct {
	EverySteps          int64   `json:"every_steps"`            // fixed save interval in steps; 0 = Young/Daly (GPU-298)
	BytesPerParam       float64 `json:"bytes_per_param"`        // checkpoint bytes per saved parameter: fp32 weight 4 + Adam moments 8 (GPU-261)
	WriteBytesPerSecond float64 `json:"write_bytes_per_second"` // local NVMe DCP write; the sidecar uploads in parallel
	MTBFSeconds         float64 `json:"mtbf_seconds"`           // mean time between failures; unknown, so a fixed default
	MinIntervalSeconds  float64 `json:"min_interval_seconds"`
	WarmupMeasureSteps  int64   `json:"warmup_measure_steps"`
}

// Limits cap one submission's upload.
type Limits struct {
	MaxModelBytes int64 `json:"max_model_bytes"`
	MaxDataBytes  int64 `json:"max_data_bytes"`
	MaxFiles      int   `json:"max_files"`
}

// Load reads path, or the embedded default when path is empty. Unknown keys are errors so a typo
// cannot silently fall back to a zero value.
func Load(path string) (Settings, error) {
	raw := defaultSettings
	if path != "" {
		b, err := os.ReadFile(path)
		if err != nil {
			return Settings{}, fmt.Errorf("read settings: %w", err)
		}
		raw = b
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var s Settings
	if err := dec.Decode(&s); err != nil {
		return Settings{}, fmt.Errorf("parse settings: %w", err)
	}
	if err := s.check(); err != nil {
		return Settings{}, fmt.Errorf("settings: %w", err)
	}
	return s, nil
}

func (s Settings) check() error {
	var errs []error
	for key, t := range s.RecoveryCriteria {
		seen := map[string]bool{}
		for _, o := range t.Criteria {
			if !criterionName.MatchString(o.Name) || seen[o.Name] || o.Label == "" || o.Text == "" {
				errs = append(errs, fmt.Errorf("recovery_criteria %s: criterion %q needs a unique name (a-z 0-9 _ -, up to 32), label and text", key, o.Name))
			}
			seen[o.Name] = true
		}
		if t.Title == "" || !seen[CriterionBaseline] || len(t.Criteria) < 2 || len(t.Criteria) > 10 {
			errs = append(errs, fmt.Errorf("recovery_criteria %s: title and 2~10 criteria including baseline", key))
		}
	}
	if _, ok := s.FinetuneMethods[s.Training.DefaultFinetune]; !ok {
		errs = append(errs, fmt.Errorf("training.default_finetune %q is not in finetune_methods", s.Training.DefaultFinetune))
	}
	for name, m := range s.FinetuneMethods {
		if !slices.Contains(FinetuneNames, name) {
			errs = append(errs, fmt.Errorf("finetune method %s: the trainer knows %v", name, FinetuneNames))
		}
		if len(m.Strategies) == 0 {
			errs = append(errs, fmt.Errorf("finetune method %s has no strategies", name))
		}
		for _, st := range m.Strategies {
			if _, ok := s.Strategies[st]; !ok {
				errs = append(errs, fmt.Errorf("finetune method %s: strategy %s is not in strategies", name, st))
			}
		}
		if (name == "qlora") != (m.Lora != nil) {
			errs = append(errs, fmt.Errorf("finetune method %s: lora is set for qlora only", name))
		} else if m.Lora != nil && (m.Lora.R < 1 || m.Lora.Alpha < 1 || m.Lora.Dropout < 0 || m.Lora.Dropout >= 1 || len(m.Lora.TargetModules) == 0) {
			errs = append(errs, fmt.Errorf("finetune method %s: lora needs r · alpha >= 1, 0 <= dropout < 1 and target_modules", name))
		}
	}
	if _, ok := s.Strategies[s.Training.DefaultStrategy]; !ok {
		errs = append(errs, fmt.Errorf("training.default_strategy %q is not in strategies", s.Training.DefaultStrategy))
	}
	for name, st := range s.Strategies {
		if st.CheckpointFormat == "" {
			errs = append(errs, fmt.Errorf("strategy %s has no checkpoint_format", name))
		}
	}
	g := s.Training.GPUs
	if !slices.Contains(g.Options, g.Default) || g.Default > g.Max {
		errs = append(errs, fmt.Errorf("training.gpus.default %d must be an option within max %d", g.Default, g.Max))
	}
	c := s.Checkpoint
	if c.BytesPerParam <= 0 || c.WriteBytesPerSecond <= 0 || c.MTBFSeconds <= 0 || c.MinIntervalSeconds <= 0 || c.WarmupMeasureSteps < 1 ||
		c.EverySteps < 0 {
		errs = append(errs, errors.New("checkpoint values must be positive"))
	}
	for name, d := range s.NamedDatasets {
		if !datasetName.MatchString(name) {
			errs = append(errs, fmt.Errorf("named_datasets %q: the name must be a valid job name", name))
		}
		if !datasetName.MatchString(d.ID) || !strings.Contains(d.ID, "-") || d.Version < 1 {
			errs = append(errs, fmt.Errorf("named_datasets %s: id must be a fixed dataset id (with '-') and version >= 1", name))
		}
	}
	l := s.Limits
	if l.MaxModelBytes <= 0 || l.MaxDataBytes <= 0 || l.MaxFiles <= 0 {
		errs = append(errs, errors.New("limits must be positive"))
	}
	return errors.Join(errs...)
}

// WithImages returns s with the trainer and checkpoint images set from the environment. An empty
// value keeps the settings file value, so local runs without the env behave as before.
func (s Settings) WithImages(trainer, checkpoint string) Settings {
	if trainer != "" {
		s.Images.Trainer = trainer
	}
	if checkpoint != "" {
		s.Images.Checkpoint = checkpoint
	}
	return s
}

// QueueFor returns the queue that takes this many GPUs.
func (s Settings) QueueFor(gpus int) (string, error) {
	for _, q := range s.Queues {
		if slices.Contains(q.GPUs, gpus) {
			return q.Name, nil
		}
	}
	return "", fmt.Errorf("no queue takes %d GPUs", gpus)
}
