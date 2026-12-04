package repository

import (
	"encoding/json"
	"math"
	"sort"
	"strconv"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
)

type eksNode struct {
	row                   model.GPUNode
	capacity, allocatable bool
}
type eksPod struct {
	namespace, name, node, uid, phase, job, generation string
	phaseAt                                            time.Time
	containers                                         map[string]float64
	initGPU                                            bool
}

func metricValue(sample metricVector, now time.Time) (float64, time.Time, bool) {
	if len(sample.Value) != 2 {
		return 0, time.Time{}, false
	}
	var ts float64
	var text string
	if json.Unmarshal(sample.Value[0], &ts) != nil || json.Unmarshal(sample.Value[1], &text) != nil {
		return 0, time.Time{}, false
	}
	value, err := strconv.ParseFloat(text, 64)
	at := time.UnixMilli(int64(ts * 1000)).UTC()
	valid := err == nil && !math.IsNaN(value) && !math.IsInf(value, 0) && value >= 0 && value < 1e15 && now.Sub(at) <= gpuMaxAge && !at.After(now.Add(30*time.Second))
	return value, at, valid
}

// KSM container requests differ from the scheduler's effective Pod reservation.
// GPU init requests cannot reconstruct sidecar ordering: requestsKnown=false.
func eksNodes(samples []metricVector, cluster string, now time.Time, partial bool) ([]model.GPUNode, string) {
	out := []model.GPUNode{}
	nodes := map[string]*eksNode{}
	pods := map[string]*eksPod{}
	uncertain := map[string]bool{}
	var any, fresh, upSeen, up, uncertainAll bool
	for _, sample := range samples {
		m := sample.Metric
		if m["cluster"] != cluster || m["job"] != "kube-state-metrics" {
			continue
		}
		any = true
		value, at, valid := metricValue(sample, now)
		if !valid {
			if m["resource"] == "nvidia_com_gpu" {
				partial = true
				if m["node"] != "" {
					uncertain[m["node"]] = true
				} else {
					uncertainAll = true
				}
			}
			continue
		}
		fresh = true
		metric := m["__name__"]
		if metric == "up" {
			upSeen = true
			up = up || value == 1
			continue
		}
		if m["pod"] != "" {
			if m["namespace"] == "" || m["uid"] == "" {
				partial = true
				if m["resource"] == "nvidia_com_gpu" {
					if m["node"] != "" {
						uncertain[m["node"]] = true
					} else {
						uncertainAll = true
					}
				}
				continue
			}
			key := m["namespace"] + "/" + m["pod"] + "/" + m["uid"]
			p := pods[key]
			if p == nil {
				p = &eksPod{namespace: m["namespace"], name: m["pod"], uid: m["uid"], containers: map[string]float64{}}
				pods[key] = p
			}
			switch metric {
			case "kube_pod_info":
				p.node = m["node"]
			case "kube_pod_labels":
				p.job = m["label_devoops_job_id"]
				p.generation = m["label_devoops_generation"]
			case "kube_pod_status_phase":
				if value == 1 && !at.Before(p.phaseAt) {
					p.phase = m["phase"]
					p.phaseAt = at
				}
			case "kube_pod_container_resource_requests":
				if m["resource"] == "nvidia_com_gpu" && m["container"] != "" {
					p.containers[m["container"]] = max(p.containers[m["container"]], value)
					if m["node"] != "" {
						p.node = m["node"]
					}
				}
			case "kube_pod_init_container_resource_requests":
				if m["resource"] == "nvidia_com_gpu" && value > 0 {
					p.initGPU = true
					if m["node"] != "" {
						p.node = m["node"]
					}
				}
			}
			continue
		}
		name := m["node"]
		if name == "" {
			continue
		}
		n := nodes[name]
		if n == nil {
			n = &eksNode{row: model.GPUNode{Name: name, RequestsKnown: true, Pods: []model.GPUPod{}}}
			nodes[name] = n
		}
		switch metric {
		case "kube_node_status_capacity":
			if m["resource"] == "nvidia_com_gpu" {
				n.capacity = true
				n.row.Capacity = int64(value)
			}
		case "kube_node_status_allocatable":
			if m["resource"] == "nvidia_com_gpu" {
				n.allocatable = true
				n.row.Allocatable = int64(value)
			}
		case "kube_node_status_condition":
			if m["condition"] == "Ready" && m["status"] == "true" {
				n.row.ReadyKnown = true
				n.row.Ready = value == 1
			}
		case "kube_node_spec_unschedulable":
			n.row.Unschedulable = value == 1
		case "kube_node_labels":
			n.row.Product = m["label_nvidia_com_gpu_product"]
		}
	}
	if !any {
		return out, "no_data"
	}
	if !fresh {
		return out, "stale"
	}
	if !upSeen {
		return out, "no_data"
	}
	if !up {
		return out, "unavailable"
	}
	for _, p := range pods {
		n := nodes[p.node]
		if n == nil || p.node == "" || p.phase == "Succeeded" || p.phase == "Failed" {
			continue
		}
		var requested int64
		for _, value := range p.containers {
			requested += int64(value)
		}
		if requested == 0 && !p.initGPU {
			continue
		}
		if p.initGPU || p.phase == "" {
			n.row.RequestsKnown = false
		}
		n.row.Requested += requested
		n.row.Pods = append(n.row.Pods, model.GPUPod{Namespace: p.namespace, Name: p.name, JobID: p.job, Generation: p.generation, Phase: p.phase, Requested: requested})
	}
	for _, n := range nodes {
		if n.row.Capacity == 0 && n.row.Allocatable == 0 {
			continue
		}
		if !n.capacity || !n.allocatable {
			partial = true
			continue
		}
		if uncertainAll || uncertain[n.row.Name] {
			n.row.RequestsKnown = false
		}
		n.row.Registered = true
		n.row.Unallocated = max(int64(0), n.row.Allocatable-n.row.Requested)
		if !n.row.ReadyKnown || !n.row.RequestsKnown {
			partial = true
		}
		sort.Slice(n.row.Pods, func(i, j int) bool {
			return n.row.Pods[i].Namespace+"/"+n.row.Pods[i].Name < n.row.Pods[j].Namespace+"/"+n.row.Pods[j].Name
		})
		out = append(out, n.row)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	if partial {
		return out, "partial"
	}
	return out, "ok"
}
