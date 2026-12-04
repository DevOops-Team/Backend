package repository

import (
	"encoding/json"
	"os"
	"testing"
)

func TestGPUInventoryWithLiveEKSMonitoring(t *testing.T) {
	endpoint := os.Getenv("GPU_TEST_METRICS_URL")
	if endpoint == "" {
		t.Skip("live Mimir endpoint not supplied")
	}
	result, err := NewGPUInventory(endpoint, "eks-a,eks-b,eks-c").Snapshot(t.Context(), os.Getenv("GPU_TEST_CLUSTER"))
	if err != nil {
		t.Fatal(err)
	}
	if result.InventoryStatus == "error" {
		t.Fatal("Mimir query failed")
	}
	var capacity int64
	var jobs int
	for _, n := range result.Nodes {
		capacity += n.Capacity
		for _, p := range n.Pods {
			if p.JobID != "" {
				jobs++
			}
		}
	}
	t.Logf("cluster=%s nodes=%d GPU=%d linkedPods=%d inventory=%s sensors=%s", result.Cluster, len(result.Nodes), capacity, jobs, result.InventoryStatus, result.MetricsStatus)
	if path := os.Getenv("GPU_TEST_OUTPUT"); path != "" {
		raw, err := json.MarshalIndent(result, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
}
