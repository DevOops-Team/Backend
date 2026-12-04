package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/DevOops-Team/Backend/internal/model"
)

var nodeGVR = schema.GroupVersionResource{Version: "v1", Resource: "nodes"}
var podGVR = schema.GroupVersionResource{Version: "v1", Resource: "pods"}

const gpuResource = "nvidia.com/gpu"
const gpuMaxAge = 120 * time.Second

type GPUInventory struct {
	kube              *Kube
	endpoint, cluster string
	client            *http.Client
}

func NewGPUInventory(kube *Kube, endpoint, cluster string) *GPUInventory {
	return &GPUInventory{kube: kube, endpoint: strings.TrimRight(endpoint, "/"), cluster: cluster, client: &http.Client{Timeout: 4 * time.Second}}
}
func (g *GPUInventory) Snapshot(ctx context.Context) (model.GPUOverview, error) {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	nodes, err := g.kube.dyn.Resource(nodeGVR).List(ctx, metav1.ListOptions{})
	if err != nil {
		return model.GPUOverview{}, fmt.Errorf("list onprem nodes: %w", err)
	}
	// All namespaces: GPU reservations by non-training workloads also consume capacity.
	pods, err := g.kube.dyn.Resource(podGVR).List(ctx, metav1.ListOptions{})
	if err != nil {
		return model.GPUOverview{}, fmt.Errorf("list onprem pods: %w", err)
	}
	result := model.GPUOverview{Cluster: g.cluster, ObservedAt: time.Now().UTC(), Nodes: []model.GPUNode{}}
	byNode := map[string][]model.GPUPod{}
	for _, p := range pods.Items {
		phase := nestedText(p.Object, "status", "phase")
		node := nestedText(p.Object, "spec", "nodeName")
		if node == "" || phase == "Succeeded" || phase == "Failed" {
			continue
		}
		count := podGPURequest(p.Object)
		if count == 0 {
			continue
		}
		labels := p.GetLabels()
		byNode[node] = append(byNode[node], model.GPUPod{Namespace: p.GetNamespace(), Name: p.GetName(), JobID: labels[model.JobIDLabel], Generation: labels[model.GenerationLabel], Phase: phase, Requested: count})
	}
	for _, n := range nodes.Items {
		capText := nestedText(n.Object, "status", "capacity", gpuResource)
		allocText := nestedText(n.Object, "status", "allocatable", gpuResource)
		ready, _ := conditionOf(&n, "Ready")
		cordon, _, _ := unstructured.NestedBool(n.Object, "spec", "unschedulable")
		row := model.GPUNode{Name: n.GetName(), Ready: ready, Unschedulable: cordon, Registered: capText != "" || allocText != "", Product: n.GetLabels()["nvidia.com/gpu.product"], Capacity: quantity(capText), Allocatable: quantity(allocText), Pods: byNode[n.GetName()]}
		if row.Pods == nil {
			row.Pods = []model.GPUPod{}
		}
		sort.Slice(row.Pods, func(i, j int) bool {
			return row.Pods[i].Namespace+"/"+row.Pods[i].Name < row.Pods[j].Namespace+"/"+row.Pods[j].Name
		})
		for _, p := range row.Pods {
			row.Requested += p.Requested
		}
		row.Unallocated = max(int64(0), row.Allocatable-row.Requested)
		result.Nodes = append(result.Nodes, row)
	}
	sort.Slice(result.Nodes, func(i, j int) bool { return result.Nodes[i].Name < result.Nodes[j].Name })
	result.Devices, result.MetricsStatus = g.metrics(ctx)
	// A stale series for a removed node must never resurrect that node in the current inventory.
	live := map[string]bool{}
	for _, n := range result.Nodes {
		live[n.Name] = true
	}
	devices := []model.GPUDevice{}
	for _, d := range result.Devices {
		if live[d.Node] {
			devices = append(devices, d)
		}
	}
	result.Devices = devices
	if len(devices) == 0 && (result.MetricsStatus == "ok" || result.MetricsStatus == "partial") {
		result.MetricsStatus = "no_data"
	}
	return result, nil
}
func nestedText(obj map[string]any, path ...string) string {
	v, _, _ := unstructured.NestedString(obj, path...)
	return v
}
func quantity(raw string) int64 {
	q, err := resource.ParseQuantity(raw)
	if err != nil {
		return 0
	}
	return max(int64(0), q.Value())
}
func containerGPU(c map[string]any) int64 {
	raw := nestedText(c, "resources", "requests", gpuResource)
	if raw == "" {
		raw = nestedText(c, "resources", "limits", gpuResource)
	}
	return quantity(raw)
}

// Effective scheduling request includes sequential init peaks and restartable sidecars.
func podGPURequest(p map[string]any) int64 {
	containers, _, _ := unstructured.NestedSlice(p, "spec", "containers")
	var regular, sidecars, peak int64
	for _, item := range containers {
		c, _ := item.(map[string]any)
		regular += containerGPU(c)
	}
	inits, _, _ := unstructured.NestedSlice(p, "spec", "initContainers")
	for _, item := range inits {
		c, _ := item.(map[string]any)
		count := containerGPU(c)
		if nestedText(c, "restartPolicy") == "Always" {
			sidecars += count
			peak = max(peak, sidecars)
		} else {
			peak = max(peak, sidecars+count)
		}
	}
	return max(regular+sidecars, peak) + quantity(nestedText(p, "spec", "overhead", gpuResource))
}

type metricVector struct {
	Metric map[string]string `json:"metric"`
	Value  []json.RawMessage `json:"value"`
}

func (g *GPUInventory) metrics(ctx context.Context) ([]model.GPUDevice, string) {
	empty := []model.GPUDevice{}
	if g.endpoint == "" {
		return empty, "unconfigured"
	}
	query := `{__name__=~"DCGM_FI_DEV_(GPU_UTIL|FB_USED|FB_FREE|GPU_TEMP)",cluster=` + strconv.Quote(g.cluster) + `}`
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, g.endpoint+"/api/v1/query?"+url.Values{"query": {query}, "timeout": {"3s"}}.Encode(), nil)
	if err != nil {
		return empty, "error"
	}
	res, err := g.client.Do(req)
	if err != nil {
		return empty, "error"
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return empty, "error"
	}
	var response struct {
		Status   string   `json:"status"`
		Warnings []string `json:"warnings"`
		Data     struct {
			ResultType string         `json:"resultType"`
			Result     []metricVector `json:"result"`
		} `json:"data"`
	}
	if json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(&response) != nil || response.Status != "success" || response.Data.ResultType != "vector" {
		return empty, "error"
	}
	now := time.Now()
	byID := map[string]*model.GPUDevice{}
	partial := len(response.Warnings) > 0
	for _, sample := range response.Data.Result {
		m := sample.Metric
		if m["cluster"] != g.cluster || m["node"] == "" || len(sample.Value) != 2 {
			continue
		}
		uuid, index := m["UUID"], m["gpu"]
		if uuid == "" && index == "" {
			continue
		}
		var ts float64
		var raw string
		if json.Unmarshal(sample.Value[0], &ts) != nil || json.Unmarshal(sample.Value[1], &raw) != nil {
			partial = true
			continue
		}
		key := m["node"] + "/" + uuid + "/" + index
		d := byID[key]
		if d == nil {
			d = &model.GPUDevice{Node: m["node"], UUID: uuid, Index: index, Product: m["modelName"]}
			byID[key] = d
		}
		at := time.UnixMilli(int64(ts * 1000)).UTC()
		value, err := strconv.ParseFloat(raw, 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 || value >= 1e15 || now.Sub(at) > gpuMaxAge || at.After(now.Add(30*time.Second)) {
			partial = true
			continue
		}
		if at.After(d.SampledAt) {
			d.SampledAt = at
		}
		switch m["__name__"] {
		case "DCGM_FI_DEV_GPU_UTIL":
			if value <= 100 {
				d.Utilization = &value
			}
		case "DCGM_FI_DEV_FB_USED":
			d.MemoryUsedMiB = &value
		case "DCGM_FI_DEV_FB_FREE":
			d.MemoryFreeMiB = &value
		case "DCGM_FI_DEV_GPU_TEMP":
			if value <= 200 {
				d.Temperature = &value
			}
		}
	}
	if len(byID) == 0 {
		return empty, "no_data"
	}
	for _, d := range byID {
		if d.Utilization == nil || d.MemoryUsedMiB == nil || d.MemoryFreeMiB == nil || d.Temperature == nil {
			partial = true
		}
		empty = append(empty, *d)
	}
	sort.Slice(empty, func(i, j int) bool {
		return empty[i].Node+"/"+empty[i].UUID+"/"+empty[i].Index < empty[j].Node+"/"+empty[j].UUID+"/"+empty[j].Index
	})
	if partial {
		return empty, "partial"
	}
	return empty, "ok"
}
