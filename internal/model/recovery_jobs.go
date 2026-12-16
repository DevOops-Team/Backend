package model

import "time"

type RecoveryJob struct {
	Key     string        `json:"key"`
	JobID   string        `json:"jobId,omitempty"`
	Current IncidentEvent `json:"current"`
	Status  string        `json:"status"`
}

type RecoveryJobQuery struct {
	JobID, Cluster, Cause, Status string
	From, Until                   time.Time
	Offset                        int
}

type RecoveryJobPage struct {
	Jobs []RecoveryJob `json:"jobs"`
}

type RecoveryJobCounts struct {
	Counts map[string]int `json:"counts"`
}
