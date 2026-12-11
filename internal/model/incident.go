package model

import "time"

type IncidentEvent struct {
	InitFailureCode       string    `json:"initFailureCode,omitempty"`
	VPNIncident           bool      `json:"vpnIncident,omitempty"`
	CurrentRecoveryState  string    `json:"currentRecoveryState,omitempty"`
	CurrentRecoveryReason string    `json:"currentRecoveryReason,omitempty"`
	RelatedRecoveryID     string    `json:"relatedRecoveryId,omitempty"`
	SourceEventID         string    `json:"sourceEventId,omitempty"`
	FaultEventID          string    `json:"faultEventId,omitempty"`
	DedupKey              string    `json:"dedupKey,omitempty"`
	RecoveryAction        string    `json:"recoveryAction,omitempty"`
	RecoveryState         string    `json:"recoveryState,omitempty"`
	Topic                 string    `json:"topic"`
	SuggestedAction       string    `json:"suggestedAction"`
	ID                    string    `json:"id"`
	Type                  string    `json:"type"`
	Time                  time.Time `json:"time"`
	JobID                 string    `json:"jobId,omitempty"`
	Generation            *int      `json:"generation"`
	Cluster               string    `json:"cluster"`
	Node                  string    `json:"node"`
	Source                string    `json:"source"`
	Class                 string    `json:"class"`
	Origin                string    `json:"origin"`
	Category              string    `json:"category"`
	RecoveryID            string    `json:"recoveryId"`
	Phase                 string    `json:"phase"`
	Reason                string    `json:"reason"`
	Message               string    `json:"message"`
}
type IncidentPage struct {
	Items      []IncidentEvent `json:"items"`
	NextCursor *string         `json:"nextCursor"`
}
type IncidentQuery struct {
	JobID, Origin, RecoveryID, Cursor string
	IncludeLifecycle                  bool
	Before                            *time.Time
	BeforeID                          string
	Limit                             int
}
