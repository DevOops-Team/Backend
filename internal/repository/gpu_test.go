package repository

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
)

func TestGPUInventoryCountsBoundNonterminalPodsAndInitPeak(t *testing.T) {
	node := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "Node", "metadata": map[string]any{"name": "gpu-node"}, "status": map[string]any{"capacity": map[string]any{"nvidia.com/gpu": "8"}, "allocatable": map[string]any{"nvidia.com/gpu": "7"}, "conditions": []any{map[string]any{"type": "Ready", "status": "True"}}}}}
	pod := func(name, phase, node string, count string) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "Pod", "metadata": map[string]any{"name": name, "namespace": "training", "labels": map[string]any{"devoops/job-id": "abc123"}}, "spec": map[string]any{"nodeName": node, "containers": []any{map[string]any{"name": "trainer", "resources": map[string]any{"limits": map[string]any{"nvidia.com/gpu": count}}}}}, "status": map[string]any{"phase": phase}}}
	}
	active := pod("active", "Pending", "gpu-node", "1")
	_ = unstructured.SetNestedSlice(active.Object, []any{map[string]any{"name": "init", "resources": map[string]any{"requests": map[string]any{"nvidia.com/gpu": "2"}}}}, "spec", "initContainers")
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{nodeGVR: "NodeList", podGVR: "PodList"}, node, active, pod("done", "Succeeded", "gpu-node", "4"), pod("unbound", "Pending", "", "4"))
	inv := NewGPUInventory(&Kube{dyn: client}, "", "onprem-manager")
	result, err := inv.Snapshot(context.Background())
	if err != nil || len(result.Nodes) != 1 {
		t.Fatalf("%+v %v", result, err)
	}
	n := result.Nodes[0]
	if n.Capacity != 8 || n.Allocatable != 7 || n.Requested != 2 || n.Unallocated != 5 || len(n.Pods) != 1 {
		t.Fatalf("%+v", n)
	}
	if result.MetricsStatus != "unconfigured" {
		t.Fatal(result.MetricsStatus)
	}
	for _, action := range client.Actions() {
		if action.GetVerb() != "list" {
			t.Fatalf("GPU inventory must remain read-only: %s", action.GetVerb())
		}
	}

}

func TestGPUMetricsAreClusterScopedAndStaleValuesAreNeverZero(t *testing.T) {
	now := time.Now().Unix()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/prometheus/api/v1/query" || !strings.Contains(r.URL.Query().Get("query"), `cluster="onprem-manager"`) {
			t.Errorf("bad query %s", r.URL)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"DCGM_FI_DEV_GPU_UTIL","cluster":"onprem-manager","node":"gpu-node","UUID":"GPU-1","gpu":"0"},"value":[` + strconv.FormatInt(now, 10) + `,"25"]},{"metric":{"__name__":"DCGM_FI_DEV_GPU_TEMP","cluster":"onprem-manager","node":"gpu-node","UUID":"GPU-1","gpu":"0"},"value":[1,"55"]},{"metric":{"__name__":"DCGM_FI_DEV_GPU_UTIL","cluster":"eks-a","node":"gpu-node","UUID":"GPU-other"},"value":[` + strconv.FormatInt(now, 10) + `,"90"]}]}}`))
	}))
	defer server.Close()
	inv := NewGPUInventory(nil, server.URL+"/prometheus", "onprem-manager")
	devices, status := inv.metrics(context.Background())
	if status != "partial" || len(devices) != 1 || devices[0].Utilization == nil || *devices[0].Utilization != 25 || devices[0].Temperature != nil {
		t.Fatalf("%+v %s", devices, status)
	}
}

func TestGPURequestIncludesRestartableSidecarsAndOverhead(t *testing.T) {
	resourceContainer := func(n string, sidecar bool) map[string]any {
		c := map[string]any{"resources": map[string]any{"requests": map[string]any{gpuResource: n}}}
		if sidecar {
			c["restartPolicy"] = "Always"
		}
		return c
	}
	pod := map[string]any{"spec": map[string]any{"containers": []any{resourceContainer("1", false)}, "initContainers": []any{resourceContainer("2", true), resourceContainer("4", false), resourceContainer("1", true)}, "overhead": map[string]any{gpuResource: "1"}}}
	if count := podGPURequest(pod); count != 7 {
		t.Fatalf("effective GPU request %d, want 7", count)
	}
}
func TestGPUMetricsBackendFailureIsNotAnEmptySuccess(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) }))
	defer server.Close()
	devices, status := NewGPUInventory(nil, server.URL, "onprem-manager").metrics(t.Context())
	if status != "error" || len(devices) != 0 {
		t.Fatalf("%+v %s", devices, status)
	}
}
