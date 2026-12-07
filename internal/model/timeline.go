package model

import "time"

// TimelineEntry is one item of the job screen's timeline (GPU-368, Data db/017 data.v_job_timeline).
// Only what the user should see: start, the user's stop and restart, resume, completion and a training failure
// the recovery refused (the user's code). Placement steps, checkpoints and recovery stages stay out.
type TimelineEntry struct {
	Time       time.Time `json:"time"`
	Generation int       `json:"generation"`
	Kind       string    `json:"kind"` // Timeline* below
	Cluster    string    `json:"cluster,omitempty"`
	FromStep   *int64    `json:"fromStep,omitempty"` // resumed: the approved checkpoint step it continued from
	Message    string    `json:"message,omitempty"`  // failed: the refusal reason
}

const (
	TimelineStarted          = "started"
	TimelineUserStopped      = "user_stopped"
	TimelineRestartRequested = "restart_requested"
	TimelineResumed          = "resumed"
	TimelineCompleted        = "completed"
	TimelineFailed           = "failed"
)
