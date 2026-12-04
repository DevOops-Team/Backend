package model

import "time"

// Counts are Kubernetes nvidia.com/gpu resource units, not physical-device utilization.
type GPUOverview struct {
	Clusters        []string    `json:"clusters"`
	InventoryStatus string      `json:"inventoryStatus"`
	Cluster         string      `json:"cluster"`
	ObservedAt      time.Time   `json:"observedAt"`
	MetricsStatus   string      `json:"metricsStatus"`
	Nodes           []GPUNode   `json:"nodes"`
	Devices         []GPUDevice `json:"devices"`
}
type GPUNode struct {
	RequestsKnown bool     `json:"requestsKnown"`
	ReadyKnown    bool     `json:"readyKnown"`
	Name          string   `json:"name"`
	Ready         bool     `json:"ready"`
	Unschedulable bool     `json:"unschedulable"`
	Registered    bool     `json:"registered"`
	Product       string   `json:"product"`
	Capacity      int64    `json:"capacity"`
	Allocatable   int64    `json:"allocatable"`
	Requested     int64    `json:"requested"`
	Unallocated   int64    `json:"unallocated"`
	Pods          []GPUPod `json:"pods"`
}
type GPUPod struct {
	Namespace  string `json:"namespace"`
	Name       string `json:"name"`
	JobID      string `json:"jobId"`
	Generation string `json:"generation"`
	Phase      string `json:"phase"`
	Requested  int64  `json:"requested"`
}
type GPUDevice struct {
	Node          string    `json:"node"`
	UUID          string    `json:"uuid"`
	Index         string    `json:"index"`
	Product       string    `json:"product"`
	SampledAt     time.Time `json:"sampledAt"`
	Utilization   *float64  `json:"utilization"`
	MemoryUsedMiB *float64  `json:"memoryUsedMiB"`
	MemoryFreeMiB *float64  `json:"memoryFreeMiB"`
	Temperature   *float64  `json:"temperature"`
}
