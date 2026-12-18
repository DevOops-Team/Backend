// Package jobspec renders the JobSet a training job is submitted as, following Confluence 「JobSet
// 템플릿 (합의안)」 v6 (ADR-12). The object is stored in S3 as jobset.json and sent to the management
// cluster unchanged; recovery re-submits that stored copy with only the §6 values changed.
//
// Pod (rank r, GPU 1):
//
//	[init]    ckpt-init          generation · owner check, config.json → /code, dataset (model · data · the user's
//	                             train.py) → /data, approved checkpoint → /ckpt
//	[sidecar] ckpt-sidecar       /ckpt → S3, rank 0: manifest · approval · heartbeat · Kafka checkpoint.approved,
//	                             /progress/progress.json → Kafka job.progress (GPU-141 · GPU-146)
//	[main]    trainer            torchrun /data/code/train.py (the user's script; the image is only the environment)
//
// The uploaded model folder and train.py are part of the dataset (/data/model, /data/code/train.py), so
// ckpt-init needs no extra URI and checks them against the dataset manifest like the data files.
package jobspec

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/DevOops-Team/Backend/internal/settings"
)

// train.py (rank 0) overwrites its progress here; the ckpt-sidecar reads it and sends job.progress.
const (
	progressVolume = "progress"
	progressDir    = "/progress"
	progressFile   = progressDir + "/progress.json"
)

const (
	replicatedJobName = "workers"

	codeDir    = "/code"
	dataDir    = "/data"
	ckptDir    = "/ckpt"
	trainEntry = dataDir + "/code/train.py" // uploaded with the dataset (service trainName)

	// ClusterInfoConfigMap is the per-worker ConfigMap that tells ckpt-init · ckpt-sidecar which cluster
	// they run on (the JobSet is copied unchanged to every worker, so env values cannot say it).
	ClusterInfoConfigMap = "devoops-cluster-info"

	// metricsPort: devoops_ckpt (Data trainer/) serves the training metrics on :8000 unless METRICS_PORT says
	// otherwise (Monitoring docs/training-metrics.md). The worker's Prometheus Agent only scrapes pods that
	// carry the prometheus.io annotations, so the pod template sets them (GPU-217).
	metricsPort = 8000

	// The ckpt-sidecar touches this file every loop (Data checkpoint/ckpt/sidecar.py ALIVE_FILE, ADR-44).
	sidecarAliveFile    = "/tmp/sidecar-alive"
	sidecarAliveSeconds = 300
)

// Input is everything that varies per job. Render has no side effects, so recovery can render
// the same way from a stored job.
type Input struct {
	JobID                 string
	Generation            int
	Name                  string
	Model                 string
	Strategy              string
	Finetune              string // full · qlora (GPU-262), annotation only: train.py reads config.json
	GPUs                  int
	DatasetID             string
	DatasetVersion        int
	DatasetManifestSHA256 string
	ConfigSHA256          string
	CheckpointFormat      string
	Hyperparameters       map[string]any
	ExpID                 string // experiment the job belongs to; "" outside an experiment (GPU-172)
	FFTest                string // failure-judgment test name -> label devoops/ff-test (ADR-55)
	Queue                 string
	Namespace             string
	Region                string
	Bucket                string
	FencingTable          string
	KafkaBootstrap        string
	KafkaTopic            string
	Settings              settings.Settings
}

// Render builds the JobSet. Every value is a JSON type (string, int64, bool, []any, map[string]any)
// so the object can be deep-copied by the Kubernetes client.
func Render(in Input) (*unstructured.Unstructured, error) {
	if in.Settings.Images.Trainer == "" || in.Settings.Images.Checkpoint == "" {
		return nil, fmt.Errorf("trainer and checkpoint images are required (TRAINER_IMAGE, CHECKPOINT_IMAGE)")
	}
	name := model.JobSetName(in.JobID, in.Generation)
	generation := strconv.Itoa(in.Generation)

	hyper := in.Hyperparameters
	if hyper == nil {
		hyper = map[string]any{}
	}
	hyperJSON, err := json.Marshal(hyper)
	if err != nil {
		return nil, fmt.Errorf("encode hyperparameters: %w", err)
	}

	labels := map[string]any{
		model.QueueLabel:      in.Queue,
		model.JobIDLabel:      in.JobID,
		model.GenerationLabel: generation,
	}
	if pc := in.Settings.PriorityClasses.Training; pc != "" {
		labels[model.PriorityClassLabel] = pc
	}
	if in.FFTest != "" {
		labels[model.FFTestLabel] = in.FFTest
	}
	annotations := map[string]any{
		model.StrategyAnnotation:        in.Strategy,
		model.FinetuneAnnotation:        in.Finetune,
		model.WorldSizeAnnotation:       strconv.Itoa(in.GPUs),
		model.ModelAnnotation:           in.Model,
		model.DatasetAnnotation:         fmt.Sprintf("%s/v%d", in.DatasetID, in.DatasetVersion),
		model.ConfigSHA256Annotation:    in.ConfigSHA256,
		model.NameAnnotation:            in.Name,
		model.HyperparametersAnnotation: string(hyperJSON),
	}
	if in.ExpID != "" {
		annotations[model.ExpIDAnnotation] = in.ExpID
	}

	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": model.JobSetAPIVersion,
		"kind":       model.JobSetKind,
		"metadata": map[string]any{
			"name":        name,
			"namespace":   in.Namespace,
			"labels":      labels,
			"annotations": annotations,
		},
		"spec": map[string]any{
			"failurePolicy": map[string]any{"maxRestarts": int64(0)}, // 재시작은 복구 컨트롤러만
			"successPolicy": map[string]any{"operator": "All"},
			"network":       map[string]any{"enableDNSHostnames": true, "subdomain": name},
			"replicatedJobs": []any{map[string]any{
				"name":     replicatedJobName,
				"replicas": int64(1),
				"template": map[string]any{"spec": map[string]any{
					"completionMode":       "Indexed", // Pod 번호 0..N-1 = node rank
					"completions":          int64(in.GPUs),
					"parallelism":          int64(in.GPUs),
					"backoffLimit":         int64(0),
					"podReplacementPolicy": "Failed", // 옛 Pod가 끝나기 전 대체 Pod 금지 = 자기 펜싱 증거 조건 (GPU-279)
					"template": map[string]any{
						"metadata": map[string]any{
							"labels": map[string]any{
								model.GPUGroupLabel:   model.GPUGroupValue,
								model.JobIDLabel:      in.JobID,
								model.GenerationLabel: generation,
							},
							"annotations": map[string]any{
								"prometheus.io/scrape": "true",
								"prometheus.io/port":   strconv.Itoa(metricsPort),
								"prometheus.io/path":   "/metrics",
							},
						},
						"spec": renderPod(in, name, generation),
					},
				}},
			}},
		},
	}}, nil
}

func renderPod(in Input, name, generation string) map[string]any {
	pod := in.Settings.Pod
	group := map[string]any{"matchLabels": map[string]any{model.GPUGroupLabel: model.GPUGroupValue}}
	inits := []any{ckptInit(in, generation), ckptSidecar(in, generation)}
	spec := map[string]any{
		"restartPolicy":                 "Never",
		"terminationGracePeriodSeconds": pod.TerminationGraceSeconds, // 긴급 저장 없음, 주기 저장만
		"securityContext": map[string]any{ // ckpt-agent runs as 1000 and shares /ckpt with the trainer
			"runAsUser":  pod.RunAsUser,
			"runAsGroup": pod.RunAsUser,
			"fsGroup":    pod.RunAsUser,
		},
		"affinity": map[string]any{
			"podAffinity": required(map[string]any{ // 같은 AZ
				"labelSelector":     group,
				"namespaceSelector": map[string]any{}, // spare placeholders live in another namespace
				"topologyKey":       "topology.kubernetes.io/zone",
			}),
			"podAntiAffinity": required(map[string]any{ // 노드당 1개
				"labelSelector":     group,
				"namespaceSelector": map[string]any{},
				"topologyKey":       "kubernetes.io/hostname",
			}),
		},
		"tolerations": []any{map[string]any{"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoSchedule"}},
		"volumes": []any{ // 노드 로컬 NVMe emptyDir
			emptyDir("ckpt", map[string]any{"sizeLimit": pod.CkptSize}),
			emptyDir("data", map[string]any{"sizeLimit": pod.DataSize}),
			emptyDir("code", map[string]any{"sizeLimit": "10Mi"}),
			emptyDir(progressVolume, map[string]any{"sizeLimit": "10Mi"}),
			emptyDir("dshm", map[string]any{"medium": "Memory", "sizeLimit": pod.ShmSize}),
		},
		"initContainers": inits,
		"containers":     []any{trainer(in, name, generation)},
	}
	if sa := in.Settings.ServiceAccount; sa != "" {
		spec["serviceAccountName"] = sa
	}
	return spec
}

// agentEnv is what ckpt-init and ckpt-sidecar share (Data checkpoint/ckpt/config.py).
func agentEnv(in Input, generation string) []any {
	return []any{
		// Identify the exact Pod for init failure recovery and self-fencing records (GPU-346).
		map[string]any{"name": "POD_UID", "valueFrom": map[string]any{"fieldRef": map[string]any{"fieldPath": "metadata.uid"}}},
		map[string]any{"name": "POD_NAME", "valueFrom": map[string]any{"fieldRef": map[string]any{"fieldPath": "metadata.name"}}},
		env("JOB_ID", in.JobID),
		env("GENERATION", generation),
		env("AWS_REGION", in.Region),
		env("CKPT_BUCKET", in.Bucket),
		env("FENCING_TABLE", in.FencingTable),
		env("CONFIG_SHA256", in.ConfigSHA256),
		env("CHECKPOINT_FORMAT", in.CheckpointFormat),
		env("WORLD_SIZE", strconv.Itoa(in.GPUs)),
		env("CKPT_DIR", ckptDir),
		map[string]any{ // rank 0 sidecar writes the manifest and approves
			"name": "RANK",
			"valueFrom": map[string]any{"fieldRef": map[string]any{
				"fieldPath": "metadata.annotations['batch.kubernetes.io/job-completion-index']",
			}},
		},
		map[string]any{
			"name": "CLUSTER_NAME",
			"valueFrom": map[string]any{"configMapKeyRef": map[string]any{
				"name": ClusterInfoConfigMap, "key": "CLUSTER_NAME",
			}},
		},
	}
}

func ckptInit(in Input, generation string) map[string]any {
	e := append(agentEnv(in, generation),
		env("CONFIG_URI", fmt.Sprintf("s3://%s/code/%s/config.json", in.Bucket, in.JobID)),
		env("DATASET_URI", fmt.Sprintf("s3://%s/datasets/%s/v%d/", in.Bucket, in.DatasetID, in.DatasetVersion)),
		env("DATASET_MANIFEST_SHA256", in.DatasetManifestSHA256),
		env("CODE_DIR", codeDir),
		env("DATA_DIR", dataDir),
		// ckpt-init reports its own failure as job.init_failed on job.lifecycle (Data #33, GPU-120 · ADR-43).
		// It reads no S3 outbox, and a failed publish does not change its exit code.
		env("KAFKA_BOOTSTRAP", in.KafkaBootstrap),
		env("KAFKA_TOPIC_LIFECYCLE", in.KafkaTopic),
		nodeName(),
	)
	return map[string]any{
		"name":    "ckpt-init",
		"image":   in.Settings.Images.Checkpoint,
		"command": []any{"python", "-m", "ckpt.init_main"},
		"env":     e,
		"volumeMounts": []any{
			mount("code", codeDir, false),
			mount("data", dataDir, false),
			mount("ckpt", ckptDir, false),
		},
		"resources": map[string]any{
			"requests": map[string]any{"cpu": "500m", "memory": "512Mi"},
			"limits":   map[string]any{"memory": "512Mi"},
		},
	}
}

func ckptSidecar(in Input, generation string) map[string]any {
	e := append(agentEnv(in, generation),
		env("PROGRESS_FILE", progressFile),
		env("KAFKA_BOOTSTRAP", in.KafkaBootstrap),
		env("KAFKA_TOPIC_LIFECYCLE", in.KafkaTopic),
		env("IMAGE_DIGEST", imageDigest(in.Settings.Images.Trainer)),
		// S3 outbox for undelivered events needs events-outbox/* write, which the trainer role lacks.
		env("OUTBOX_PREFIX", ""),
		nodeName(),
	)
	return map[string]any{
		"name":          "ckpt-sidecar",
		"image":         in.Settings.Images.Checkpoint, // 같은 이미지, 기본 CMD = 사이드카
		"restartPolicy": "Always",                      // 네이티브 사이드카
		"env":           e,
		// A sidecar that hangs alive is restarted on its own (ADR-44, GPU-213): it touches sidecarAliveFile on
		// every loop (checkpoint image 1.4.0+), and 300 s is well over the longest S3 upload in one loop. The
		// upload · approval state lives in /ckpt markers, so the restarted sidecar picks up where it was; the
		// trainer is not touched.
		"livenessProbe": map[string]any{
			"exec": map[string]any{"command": []any{"sh", "-c",
				fmt.Sprintf("test $(( $(date +%%s) - $(stat -c %%Y %s) )) -lt %d", sidecarAliveFile, sidecarAliveSeconds)}},
			"initialDelaySeconds": int64(60),
			"periodSeconds":       int64(30),
			"failureThreshold":    int64(2),
		},
		"volumeMounts": []any{
			mount("ckpt", ckptDir, false),
			mount(progressVolume, progressDir, true),
		},
		"resources": map[string]any{
			"requests": map[string]any{"cpu": "250m", "memory": "512Mi"},
			"limits":   map[string]any{"memory": "512Mi"},
		},
	}
}

func trainer(in Input, name, generation string) map[string]any {
	pod := in.Settings.Pod
	master := fmt.Sprintf("%s-%s-0-0.%s", name, replicatedJobName, name)
	script := fmt.Sprintf(`until getent hosts %s >/dev/null; do echo "waiting for %s"; sleep 2; done
ulimit -c 0
exec torchrun --nnodes=%d --nproc-per-node=1 --node-rank="$JOB_COMPLETION_INDEX" --master-addr=%s --master-port=%d --max-restarts=0 %s`,
		master, master, in.GPUs, master, pod.MasterPort, trainEntry)
	// exec: torchrun replaces the shell as PID 1 so the SIGTERM sent on JobSet deletion (user stop ·
	// fencing) reaches torchrun and the workers. Without it sh (PID 1) ignored SIGTERM and training ran
	// until the 60 s grace period's SIGKILL (GPU-229). The old STOP → exit 75 restore is gone: no
	// component reads 75 (ADR-43).
	// ulimit -c 0: a worker that aborts itself (SIGABRT, e.g. the NCCL watchdog "taking the entire
	// process down") was held for exactly 5 min by the node's systemd-coredump (RuntimeMaxSec=5min),
	// which then saved nothing. Core size 0 is inherited by torchrun and the workers, so they exit at
	// once and the failure is seen 5 min sooner (GPU-323, Monitoring docs/measurements/2026-11-30-fault-injection.md §5).

	return map[string]any{
		"name":    "trainer",
		"image":   in.Settings.Images.Trainer, // 학습 환경만, train.py는 /data/code에 주입
		"command": []any{"sh", "-c"},
		"args":    []any{script},
		"ports":   []any{map[string]any{"containerPort": pod.MasterPort}},
		"env": []any{ // 학습 값은 config.json, 실행 환경 값만 env
			env("JOB_ID", in.JobID),
			env("GENERATION", generation),
			env("AWS_REGION", in.Region),
			env("TRAIN_CONFIG", codeDir+"/config.json"),
			env("CONFIG_SHA256", in.ConfigSHA256),
			env("DATA_DIR", dataDir),
			env("CKPT_DIR", ckptDir),
			env("PROGRESS_FILE", progressFile),
			// g4dn.xlarge는 EFA가 없다. 노드 간 NCCL은 Pod 네트워크(eth0) TCP로 한다.
			env("NCCL_SOCKET_IFNAME", "eth0"),
			env("NCCL_IB_DISABLE", "1"),
			env("TOKENIZERS_PARALLELISM", "false"),
			env("PYTORCH_CUDA_ALLOC_CONF", "expandable_segments:True"),
			env("HOME", "/tmp"), // the pod runs as 1000 with no home; HF caches go here
		},
		"resources": map[string]any{
			"requests": map[string]any{"cpu": pod.CPURequest, "memory": pod.MemoryRequest, "nvidia.com/gpu": "1"},
			"limits":   map[string]any{"memory": pod.MemoryLimit, "nvidia.com/gpu": "1"},
		},
		"volumeMounts": []any{
			mount("code", codeDir, true),
			mount("data", dataDir, true),
			mount("ckpt", ckptDir, false),
			mount(progressVolume, progressDir, false),
			mount("dshm", "/dev/shm", false),
		},
	}
}

// imageDigest returns the sha256:… part of a pinned image, or "".
func imageDigest(image string) string {
	if _, d, ok := strings.Cut(image, "@"); ok {
		return d
	}
	return ""
}

// nodeName is the node the pod runs on, for the events ckpt-init · ckpt-sidecar send.
func nodeName() map[string]any {
	return map[string]any{
		"name":      "NODE_NAME",
		"valueFrom": map[string]any{"fieldRef": map[string]any{"fieldPath": "spec.nodeName"}},
	}
}

func required(term map[string]any) map[string]any {
	return map[string]any{"requiredDuringSchedulingIgnoredDuringExecution": []any{term}}
}

func emptyDir(name string, opts map[string]any) map[string]any {
	return map[string]any{"name": name, "emptyDir": opts}
}

func mount(volume, path string, readOnly bool) map[string]any {
	m := map[string]any{"name": volume, "mountPath": path}
	if readOnly {
		m["readOnly"] = true
	}
	return m
}

func env(name, value string) map[string]any {
	return map[string]any{"name": name, "value": value}
}
