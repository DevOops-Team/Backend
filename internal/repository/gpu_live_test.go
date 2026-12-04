package repository

import (
	"encoding/json"
	"os"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
)

// Read-only captured Node/Pod snapshots + the real Mimir query endpoint. Never writes to Kubernetes.
func TestGPUInventoryWithOnpremSnapshot(t *testing.T) {
	nodePath, podPath := os.Getenv("GPU_TEST_NODES"), os.Getenv("GPU_TEST_PODS")
	if nodePath == "" || podPath == "" {
		t.Skip("onprem snapshots not supplied")
	}
	var objects []runtime.Object
	for _, path := range []string{nodePath, podPath} {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var list unstructured.UnstructuredList
		if err = json.Unmarshal(raw, &list); err != nil {
			t.Fatal(err)
		}
		for i := range list.Items {
			objects = append(objects, list.Items[i].DeepCopy())
		}
	}
	client := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{nodeGVR: "NodeList", podGVR: "PodList"}, objects...)
	result, err := NewGPUInventory(&Kube{dyn: client}, os.Getenv("GPU_TEST_METRICS_URL"), "onprem-manager").Snapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Nodes) == 0 {
		t.Fatal("expected actual onprem nodes")
	}
	var capacity int64
	for _, n := range result.Nodes {
		capacity += n.Capacity
	}
	t.Logf("nodes=%d registered GPU units=%d metrics=%s", len(result.Nodes), capacity, result.MetricsStatus)
	if out := os.Getenv("GPU_TEST_OUTPUT"); out != "" {
		raw, err := json.MarshalIndent(result, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(out, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
}
