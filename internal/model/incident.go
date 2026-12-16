package model

import (
	"encoding/json"
	"time"
)

type IncidentPlacementNode struct {
	Name     string `json:"name"`
	Relation string `json:"relation"`
}
type IncidentPlacement struct {
	Cluster               string                  `json:"cluster"`
	Generation            int                     `json:"generation"`
	SourceEventID         string                  `json:"sourceEventId"`
	PreviousCluster       string                  `json:"previousCluster,omitempty"`
	PreviousNodes         []string                `json:"previousNodes,omitempty"`
	PreviousSourceEventID string                  `json:"previousSourceEventId,omitempty"`
	Evidence              string                  `json:"evidence"`
	Nodes                 []IncidentPlacementNode `json:"nodes"`
}
type IncidentEvent struct {
	Placement                *IncidentPlacement `json:"placement,omitempty"`
	InitFailureSourceEventID string             `json:"initFailureSourceEventId,omitempty"`
	Raw                      json.RawMessage    `json:"raw,omitempty"`
	InitDetail               json.RawMessage    `json:"initDetail,omitempty"`
	InitReason               string             `json:"initReason,omitempty"`
	RawStatus                string             `json:"rawStatus,omitempty"`
	RawSourceEventID         string             `json:"rawSourceEventId,omitempty"`
	InitFailureCode          string             `json:"initFailureCode,omitempty"`
	VPNIncident              bool               `json:"vpnIncident,omitempty"`
	CurrentRecoveryState     string             `json:"currentRecoveryState,omitempty"`
	CurrentRecoveryReason    string             `json:"currentRecoveryReason,omitempty"`
	RelatedRecoveryID        string             `json:"relatedRecoveryId,omitempty"`
	SourceEventID            string             `json:"sourceEventId,omitempty"`
	FaultEventID             string             `json:"faultEventId,omitempty"`
	DedupKey                 string             `json:"dedupKey,omitempty"`
	RecoveryAction           string             `json:"recoveryAction,omitempty"`
	RecoveryState            string             `json:"recoveryState,omitempty"`
	Topic                    string             `json:"topic"`
	SuggestedAction          string             `json:"suggestedAction"`
	ID                       string             `json:"id"`
	Type                     string             `json:"type"`
	Time                     time.Time          `json:"time"`
	JobID                    string             `json:"jobId,omitempty"`
	Generation               *int               `json:"generation"`
	Cluster                  string             `json:"cluster"`
	Node                     string             `json:"node"`
	Source                   string             `json:"source"`
	Class                    string             `json:"class"`
	Origin                   string             `json:"origin"`
	Category                 string             `json:"category"`
	RecoveryID               string             `json:"recoveryId"`
	Phase                    string             `json:"phase"`
	Reason                   string             `json:"reason"`
	Message                  string             `json:"message"`
}
type IncidentPage struct {
	Items      []IncidentEvent `json:"items"`
	NextCursor *string         `json:"nextCursor"`
}
type IncidentQuery struct {
	JobID, Origin, RecoveryID, Cursor string
	EventID                           string
	IncludeLifecycle                  bool
	IncludeRaw                        bool
	Before                            *time.Time
	BeforeID                          string
	Limit                             int
}

type IncidentLogs struct {
	Status string            `json:"status"`
	Start  time.Time         `json:"start,omitzero"`
	End    time.Time         `json:"end,omitzero"`
	Lines  []IncidentLogLine `json:"lines"`
}

type IncidentLogLine struct {
	Time      time.Time `json:"time"`
	Cluster   string    `json:"cluster"`
	Pod       string    `json:"pod"`
	Container string    `json:"container"`
	Message   string    `json:"message"`
}
