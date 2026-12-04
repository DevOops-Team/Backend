package repository

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func gpuSample(name string, value float64, labels map[string]string) metricVector {
	m := map[string]string{"__name__": name, "cluster": "eks-a", "job": "kube-state-metrics"}
	for k, v := range labels {
		m[k] = v
	}
	return metricVector{Metric: m, Value: []json.RawMessage{json.RawMessage(strconv.FormatInt(time.Now().Unix(), 10)), json.RawMessage(strconv.Quote(strconv.FormatFloat(value, 'f', -1, 64)))}}
}
func eksFixture() []metricVector {
	node := map[string]string{"node": "gpu-node"}
	gpu := map[string]string{"node": "gpu-node", "resource": "nvidia_com_gpu"}
	return []metricVector{gpuSample("up", 1, nil), gpuSample("kube_node_info", 1, node), gpuSample("kube_node_status_capacity", 2, gpu), gpuSample("kube_node_status_allocatable", 2, gpu), gpuSample("kube_node_spec_unschedulable", 0, node), gpuSample("kube_node_status_condition", 1, map[string]string{"node": "gpu-node", "condition": "Ready", "status": "true"})}
}
func TestEKSInventoryDeduplicatesActivePodUIDAndExcludesManager(t *testing.T) {
	samples := eksFixture()
	labels := map[string]string{"node": "gpu-node", "namespace": "training", "pod": "trainer-0", "uid": "current", "container": "trainer", "resource": "nvidia_com_gpu"}
	samples = append(samples, gpuSample("kube_pod_container_resource_requests", 1, labels), gpuSample("kube_pod_container_resource_requests", 1, labels), gpuSample("kube_pod_info", 1, labels), gpuSample("kube_pod_status_phase", 1, map[string]string{"namespace": "training", "pod": "trainer-0", "uid": "current", "phase": "Running"}), gpuSample("kube_pod_labels", 1, map[string]string{"namespace": "training", "pod": "trainer-0", "uid": "current", "label_devoops_job_id": "abc123", "label_devoops_generation": "2"}))
	old := map[string]string{"node": "gpu-node", "namespace": "training", "pod": "trainer-0", "uid": "old", "container": "trainer", "resource": "nvidia_com_gpu"}
	samples = append(samples, gpuSample("kube_pod_container_resource_requests", 1, old), gpuSample("kube_pod_status_phase", 1, map[string]string{"namespace": "training", "pod": "trainer-0", "uid": "old", "phase": "Succeeded"}), gpuSample("kube_node_status_capacity", 99, map[string]string{"cluster": "onprem-manager", "node": "manager", "resource": "nvidia_com_gpu"}))
	nodes, status := eksNodes(samples, "eks-a", time.Now(), false)
	if status != "ok" || len(nodes) != 1 || nodes[0].Requested != 1 || nodes[0].Unallocated != 1 || len(nodes[0].Pods) != 1 || nodes[0].Pods[0].JobID != "abc123" || nodes[0].Pods[0].Generation != "2" {
		t.Fatalf("%+v %s", nodes, status)
	}
}
func TestEKSCollectionLossNeverBecomesZeroGPUs(t *testing.T) {
	for _, tc := range []struct {
		samples []metricVector
		status  string
	}{{nil, "no_data"}, {[]metricVector{gpuSample("up", 0, nil)}, "unavailable"}} {
		nodes, status := eksNodes(tc.samples, "eks-a", time.Now(), false)
		if status != tc.status || len(nodes) != 0 {
			t.Fatalf("%+v %s", nodes, status)
		}
	}
	samples := eksFixture()
	for i := range samples {
		samples[i].Value[0] = json.RawMessage("1")
	}
	_, status := eksNodes(samples, "eks-a", time.Now(), false)
	if status != "stale" {
		t.Fatal(status)
	}
}
func TestEKSInitGPUReservationsRemainExplicitlyUncertain(t *testing.T) {
	samples := append(eksFixture(), gpuSample("kube_pod_init_container_resource_requests", 2, map[string]string{"namespace": "training", "pod": "init", "uid": "i", "container": "init", "node": "gpu-node", "resource": "nvidia_com_gpu"}), gpuSample("kube_pod_status_phase", 1, map[string]string{"namespace": "training", "pod": "init", "uid": "i", "phase": "Pending"}))
	nodes, _ := eksNodes(samples, "eks-a", time.Now(), false)
	if nodes[0].RequestsKnown {
		t.Fatal("KSM lacks sidecar ordering; do not invent effective reservation")
	}
}
func TestGPUInventoryIsOnlyClusterScopedHTTPGET(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || !strings.Contains(r.URL.Query().Get("query"), `cluster="eks-a"`) {
			t.Errorf("not a fixed read-only EKS query: %s", r.URL)
		}
		samples := eksFixture()
		if strings.Contains(r.URL.Query().Get("query"), "DCGM") {
			samples = nil
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": "vector", "result": samples}})
	}))
	defer server.Close()
	reader := NewGPUInventory(server.URL, "eks-a,eks-b,onprem-manager")
	result, err := reader.Snapshot(context.Background(), "eks-a")
	if err != nil || result.Cluster != "eks-a" || len(result.Clusters) != 2 || len(result.Nodes) != 1 {
		t.Fatalf("%+v %v", result, err)
	}
	if _, err = reader.Snapshot(context.Background(), "onprem-manager"); err == nil {
		t.Fatal("manager must not be an eligible GPU target")
	}
}
func TestGPUMetricsAreClusterScopedAndStaleValuesAreNeverZero(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		samples := []metricVector{gpuSample("DCGM_FI_DEV_GPU_UTIL", 25, map[string]string{"node": "gpu-node", "UUID": "GPU-1", "gpu": "0"}), gpuSample("DCGM_FI_DEV_GPU_TEMP", 55, map[string]string{"node": "gpu-node", "UUID": "GPU-1", "gpu": "0"}), gpuSample("DCGM_FI_DEV_GPU_UTIL", 90, map[string]string{"cluster": "onprem-manager", "node": "gpu-node", "UUID": "other"})}
		samples[1].Value[0] = json.RawMessage("1")
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": "vector", "result": samples}})
	}))
	defer server.Close()
	reader := NewGPUInventory(server.URL, "eks-a")
	reader.cluster = "eks-a"
	devices, status := reader.metrics(t.Context())
	if status != "partial" || len(devices) != 1 || devices[0].Utilization == nil || *devices[0].Utilization != 25 || devices[0].Temperature != nil {
		t.Fatalf("%+v %s", devices, status)
	}
}

func TestStaleGPURequestsAreNotReportedAsFreeCapacity(t *testing.T) {
	sample := gpuSample("kube_pod_container_resource_requests", 1, map[string]string{"node": "gpu-node", "namespace": "training", "pod": "old", "uid": "old", "container": "trainer", "resource": "nvidia_com_gpu"})
	sample.Value[0] = json.RawMessage("1")
	nodes, status := eksNodes(append(eksFixture(), sample), "eks-a", time.Now(), false)
	if status != "partial" || nodes[0].RequestsKnown {
		t.Fatalf("stale request shown as current zero: %+v %s", nodes, status)
	}
}
