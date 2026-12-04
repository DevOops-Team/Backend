package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
)

const gpuMaxAge = 120 * time.Second

var eksGPUName = regexp.MustCompile(`^eks-[a-z0-9]+(?:-[a-z0-9]+)*$`)

type GPUInventory struct {
	endpoint, cluster string
	clusters          []string
	client            *http.Client
}

func NewGPUInventory(endpoint, clusters string) *GPUInventory {
	names := []string{}
	seen := map[string]bool{}
	for _, name := range strings.Split(clusters, ",") {
		name = strings.TrimSpace(name)
		if eksGPUName.MatchString(name) && !seen[name] {
			names = append(names, name)
			seen[name] = true
		}
	}
	return &GPUInventory{endpoint: strings.TrimRight(endpoint, "/"), clusters: names, client: &http.Client{Timeout: 4 * time.Second}}
}
func (g *GPUInventory) Snapshot(ctx context.Context, cluster string) (model.GPUOverview, error) {
	if cluster == "" && len(g.clusters) > 0 {
		cluster = g.clusters[0]
	}
	found := false
	for _, name := range g.clusters {
		if name == cluster {
			found = true
		}
	}
	if !found {
		return model.GPUOverview{}, model.ErrNotFound
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	reader := *g
	reader.cluster = cluster
	result := model.GPUOverview{Cluster: cluster, Clusters: g.clusters, ObservedAt: time.Now().UTC(), InventoryStatus: "unconfigured", MetricsStatus: "unconfigured", Nodes: []model.GPUNode{}, Devices: []model.GPUDevice{}}
	if g.endpoint == "" {
		return result, nil
	}
	selector := `,cluster=` + strconv.Quote(cluster) + `,job="kube-state-metrics"}`
	query := `{__name__=~"up|kube_node_info|kube_node_labels|kube_node_status_condition|kube_node_spec_unschedulable|kube_pod_info|kube_pod_status_phase|kube_pod_labels"` + selector +
		` or {__name__=~"kube_node_status_capacity|kube_node_status_allocatable|kube_pod_container_resource_requests|kube_pod_init_container_resource_requests",resource="nvidia_com_gpu"` + selector
	samples, partial, err := reader.query(ctx, query)
	if err != nil {
		result.InventoryStatus = "error"
		result.MetricsStatus = "error"
		return result, nil
	}
	result.Nodes, result.InventoryStatus = eksNodes(samples, cluster, time.Now(), partial)
	result.Devices, result.MetricsStatus = reader.metrics(ctx)
	live := map[string]*model.GPUNode{}
	for i := range result.Nodes {
		live[result.Nodes[i].Name] = &result.Nodes[i]
	}
	devices := []model.GPUDevice{}
	for _, d := range result.Devices {
		if node := live[d.Node]; node != nil {
			devices = append(devices, d)
			if node.Product == "" {
				node.Product = d.Product
			}
		}
	}
	result.Devices = devices
	if len(devices) == 0 && (result.MetricsStatus == "ok" || result.MetricsStatus == "partial") {
		result.MetricsStatus = "no_data"
	}
	return result, nil
}
func (g *GPUInventory) query(ctx context.Context, query string) ([]metricVector, bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, g.endpoint+"/api/v1/query?"+url.Values{"query": {query}, "timeout": {"3s"}}.Encode(), nil)
	if err != nil {
		return nil, false, err
	}
	res, err := g.client.Do(req)
	if err != nil {
		return nil, false, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, false, fmt.Errorf("metrics HTTP %d", res.StatusCode)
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
		return nil, false, fmt.Errorf("invalid metrics response")
	}
	return response.Data.Result, len(response.Warnings) > 0, nil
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
	samples, partial, err := g.query(ctx, query)
	if err != nil {
		return empty, "error"
	}

	now := time.Now()
	byID := map[string]*model.GPUDevice{}
	for _, sample := range samples {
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
