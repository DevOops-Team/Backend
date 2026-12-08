// Package config loads the server settings from environment variables.
// Defaults match the prod infra (IaC environments/prod/data) and the training namespace.
package config

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

type Config struct {
	GPUMetricsURL string // Prometheus-compatible query base, e.g. Mimir /prometheus
	GPUClusters   string // comma-separated allowed EKS metric cluster labels
	ListenAddr    string // LISTEN_ADDR
	AllowedOrigin string // ALLOWED_ORIGIN: the frontend, the only CORS origin
	Region        string // AWS_REGION
	Bucket        string // S3_BUCKET (required): the checkpoint bucket (ADR-14: one bucket for code, datasets, jobs)
	FencingTable  string // FENCING_TABLE: generation · owner · approved checkpoint (ADR-6)
	// KAFKA_BOOTSTRAP: brokers for job.lifecycle ("host:port,..."): the backend publishes job.submitted.
	// Empty = no events (local runs). Also passed to the ckpt-sidecar in the JobSet.
	RecoveryTable           string // recovery inbox table; empty disables admin HOLD controls
	HoldOperatorToken       string
	HoldOperatorActor       string
	HoldEvidenceTopic       string // dedicated request topic; empty disables evidence dispatch
	HoldEvidenceResultTopic string
	HoldEvidenceResultGroup string
	KafkaBootstrap          string
	KafkaTopic              string // KAFKA_TOPIC_LIFECYCLE
	// PGHOST: the data database (PostgreSQL gpuf_data) the screens read status · progress · timeline from,
	// as backend_ro. The other libpq variables (PGPORT · PGDATABASE · PGUSER · PGPASSWORD · PGSSLMODE)
	// are read by the driver. Empty = cluster state only (local runs).
	DatabaseHost string
	Kubeconfig   string // KUBECONFIG: empty = default loading rules
	KubeContext  string // KUBE_CONTEXT: empty = current context
	Namespace    string // TRAINING_NAMESPACE: must match 50-management
	SettingsPath string // BACKEND_SETTINGS: empty = embedded internal/settings/default.json
	// TRAINER_IMAGE (training environment, Data repo trainer/; train.py is uploaded per job) and
	// CHECKPOINT_IMAGE (ckpt-init · ckpt-sidecar, Data repo checkpoint/) for the training JobSet. Gitops sets them and the deploy bot pins the digests,
	// so a new image needs no backend build. Empty = the settings file value.
	TrainerImage    string
	CheckpointImage string
	// TIMELINE_POLL: how often the timeline tracker lists the training namespace's Events and Workloads
	// (Go duration, default 5s). Every replica lists on its own; the job screen polls every 3s.
	TimelinePoll time.Duration
}

// Load reads the configuration through getenv (os.Getenv in main, a map in tests).
func Load(getenv func(string) string) (Config, error) {
	get := func(key, fallback string) string {
		if v := getenv(key); v != "" {
			return v
		}
		return fallback
	}
	cfg := Config{
		GPUMetricsURL:     getenv("GPU_METRICS_URL"),
		GPUClusters:       get("GPU_CLUSTERS", "eks-a,eks-b,eks-c"),
		ListenAddr:        get("LISTEN_ADDR", ":8080"),
		AllowedOrigin:     get("ALLOWED_ORIGIN", "http://localhost:5173"),
		Region:            get("AWS_REGION", "us-east-2"),
		Bucket:            getenv("S3_BUCKET"),
		FencingTable:      get("FENCING_TABLE", "devoops-prod-fencing"),
		KafkaBootstrap:    getenv("KAFKA_BOOTSTRAP"),
		RecoveryTable:     strings.TrimSpace(getenv("HOLD_RECOVERY_TABLE")),
		HoldOperatorToken: getenv("HOLD_OPERATOR_TOKEN"),
		HoldOperatorActor: strings.TrimSpace(getenv("HOLD_OPERATOR_ACTOR")),
		HoldEvidenceTopic: strings.TrimSpace(getenv("HOLD_EVIDENCE_REQUEST_TOPIC")),
		KafkaTopic:        get("KAFKA_TOPIC_LIFECYCLE", "job.lifecycle"),
		DatabaseHost:      getenv("PGHOST"),
		Kubeconfig:        getenv("KUBECONFIG"),
		KubeContext:       getenv("KUBE_CONTEXT"),
		Namespace:         get("TRAINING_NAMESPACE", "training"),
		SettingsPath:      getenv("BACKEND_SETTINGS"),

		TrainerImage:    getenv("TRAINER_IMAGE"),
		CheckpointImage: getenv("CHECKPOINT_IMAGE"),
	}
	if cfg.Bucket == "" {
		return Config{}, errors.New("S3_BUCKET is required")
	}
	if cfg.RecoveryTable != "" && (cfg.RecoveryTable == cfg.FencingTable || len(cfg.HoldOperatorToken) < 32 || cfg.HoldOperatorActor == "") {
		return Config{}, errors.New("HOLD controls require a distinct recovery table, a token of at least 32 bytes, and an operator identity")
	}
	if cfg.HoldEvidenceTopic != "" && (cfg.RecoveryTable == "" || cfg.KafkaBootstrap == "" || cfg.HoldEvidenceTopic == cfg.KafkaTopic) {
		return Config{}, errors.New("HOLD evidence dispatch requires HOLD controls, Kafka brokers and a dedicated topic")
	}
	cfg.HoldEvidenceResultTopic = strings.TrimSpace(getenv("HOLD_EVIDENCE_RESULT_TOPIC"))
	cfg.HoldEvidenceResultGroup = strings.TrimSpace(getenv("HOLD_EVIDENCE_RESULT_GROUP"))
	if cfg.HoldEvidenceTopic != "" {
		if cfg.HoldEvidenceResultTopic == "" {
			cfg.HoldEvidenceResultTopic = "recovery.evidence.result"
		}
		if cfg.HoldEvidenceResultGroup == "" {
			cfg.HoldEvidenceResultGroup = "backend-hold-evidence-" + cfg.RecoveryTable
		}
	}
	if (cfg.HoldEvidenceResultTopic != "" && (cfg.HoldEvidenceTopic == "" || cfg.HoldEvidenceResultTopic == cfg.HoldEvidenceTopic || cfg.HoldEvidenceResultTopic == cfg.KafkaTopic)) ||
		(cfg.HoldEvidenceResultGroup != "" && cfg.HoldEvidenceResultTopic == "") {
		return Config{}, errors.New("HOLD result consumer requires HOLD evidence dispatch and a distinct result topic")
	}
	poll, err := time.ParseDuration(get("TIMELINE_POLL", "5s"))
	if err != nil || poll <= 0 {
		return Config{}, fmt.Errorf("TIMELINE_POLL must be a positive duration such as 5s, got %q", getenv("TIMELINE_POLL"))
	}
	cfg.TimelinePoll = poll
	return cfg, nil
}
