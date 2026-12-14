package config

import (
	"testing"
	"time"
)

func env(vars map[string]string) func(string) string {
	return func(k string) string { return vars[k] }
}

func TestLoadUsesDefaultsMatchingProdInfra(t *testing.T) {
	cfg, err := Load(env(map[string]string{"S3_BUCKET": "devoops-bucket"}))
	if err != nil {
		t.Fatal(err)
	}
	want := Config{
		GPUClusters:   "eks-a,eks-b,eks-c",
		ListenAddr:    ":8080",
		AllowedOrigin: "http://localhost:5173",
		Region:        "us-east-2",
		Bucket:        "devoops-bucket",
		RecoveryTable: "devoops-prod-recovery",
		FencingTable:  "devoops-prod-fencing",
		KafkaTopic:    "job.lifecycle",
		Namespace:     "training",
		TimelinePoll:  5 * time.Second,
	}
	if cfg != want {
		t.Errorf("cfg = %+v\nwant  %+v", cfg, want)
	}
}

func TestLoadReadsEveryVariable(t *testing.T) {
	cfg, err := Load(env(map[string]string{
		"LISTEN_ADDR":           ":9090",
		"ALLOWED_ORIGIN":        "https://app.example",
		"AWS_REGION":            "ap-northeast-2",
		"S3_BUCKET":             "b",
		"FENCING_TABLE":         "f",
		"RECOVERY_TABLE":        "r",
		"KAFKA_BOOTSTRAP":       "172.30.0.40:9092",
		"KAFKA_TOPIC_LIFECYCLE": "t",
		"KUBECONFIG":            "/kube/config",
		"KUBE_CONTEXT":          "ctx",
		"TRAINING_NAMESPACE":    "ns",
		"BACKEND_SETTINGS":      "/etc/settings.json",
		"TRAINER_IMAGE":         "ghcr.io/devoops-team/trainer@sha256:t",
		"CHECKPOINT_IMAGE":      "ghcr.io/devoops-team/checkpoint@sha256:c",
		"TIMELINE_POLL":         "10s",
		"GPU_METRICS_URL":       "http://metrics/prometheus",
		"GPU_CLUSTERS":          "eks-a,eks-b,eks-c",
	}))
	if err != nil {
		t.Fatal(err)
	}
	want := Config{
		GPUMetricsURL: "http://metrics/prometheus", GPUClusters: "eks-a,eks-b,eks-c",
		ListenAddr: ":9090", AllowedOrigin: "https://app.example", Region: "ap-northeast-2", Bucket: "b",
		RecoveryTable: "r", FencingTable: "f", KafkaBootstrap: "172.30.0.40:9092", KafkaTopic: "t",
		Kubeconfig: "/kube/config", KubeContext: "ctx", Namespace: "ns", SettingsPath: "/etc/settings.json",
		TrainerImage: "ghcr.io/devoops-team/trainer@sha256:t", CheckpointImage: "ghcr.io/devoops-team/checkpoint@sha256:c",
		TimelinePoll: 10 * time.Second,
	}
	if cfg != want {
		t.Errorf("cfg = %+v\nwant  %+v", cfg, want)
	}
}

func TestLoadRequiresBucket(t *testing.T) {
	if _, err := Load(env(nil)); err == nil {
		t.Error("loaded without S3_BUCKET")
	}
}

func TestLoadRejectsABadTimelinePoll(t *testing.T) {
	for _, v := range []string{"5", "0s", "-1s", "fast"} {
		if _, err := Load(env(map[string]string{"S3_BUCKET": "b", "TIMELINE_POLL": v})); err == nil {
			t.Errorf("TIMELINE_POLL=%q loaded", v)
		}
	}
}

func TestHoldControlsRequireSQLKafkaAndOperatorAuth(t *testing.T) {
	vars := map[string]string{"S3_BUCKET": "b", "HOLD_CONTROL_ENABLED": "true", "PGHOST": "db", "KAFKA_BOOTSTRAP": "broker:9092",
		"HOLD_OPERATOR_TOKEN": "12345678901234567890123456789012", "HOLD_OPERATOR_ACTOR": "operator", "HOLD_EVIDENCE_REQUEST_TOPIC": "recovery.evidence.request"}
	cfg, err := Load(env(vars))
	if err != nil || !cfg.HoldControlsEnabled {
		t.Fatal(cfg, err)
	}
	for _, key := range []string{"PGHOST", "KAFKA_BOOTSTRAP", "HOLD_OPERATOR_TOKEN", "HOLD_OPERATOR_ACTOR", "HOLD_EVIDENCE_REQUEST_TOPIC"} {
		value := vars[key]
		delete(vars, key)
		if _, err := Load(env(vars)); err == nil {
			t.Fatal("missing dependency accepted", key)
		}
		vars[key] = value
	}
	delete(vars, "HOLD_CONTROL_ENABLED")
	vars["HOLD_RECOVERY_TABLE"] = "must-not-be-used"
	cfg, err = Load(env(vars))
	if err != nil || cfg.HoldControlsEnabled {
		t.Fatal("legacy DDB setting enabled controls", err)
	}
}
