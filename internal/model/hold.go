package model

const (
	HoldPlacement   = "recheck_placement"
	HoldFault       = "recheck_fault"
	HoldInit        = "recheck_init"
	HoldAfterRepair = "recheck_after_repair"
)

type HoldStatus struct {
	EventID           string             `json:"sourceEventId"`
	JobID             string             `json:"jobId"`
	Generation        int                `json:"generation"`
	Cluster           string             `json:"cluster"`
	State             string             `json:"state"`
	Stage             string             `json:"stage"`
	ReasonCode        string             `json:"reasonCode"`
	BlockingEvidence  string             `json:"blockingEvidence,omitempty"`
	LastCheck         string             `json:"lastCheck,omitempty"`
	RelocationRequest string             `json:"relocationRequest,omitempty"`
	RecordedAt        int                `json:"holdRecordedAt"`
	AvailableActions  []string           `json:"availableActions"`
	LatestRequest     *HoldRequestStatus `json:"latestRequest,omitempty"`
}

type HoldRequest struct {
	ID         string `json:"requestId"`
	Action     string `json:"action"`
	Generation int    `json:"generation"`
	RecordedAt int    `json:"holdRecordedAt"`
	ReasonCode string `json:"reasonCode"`
	Note       string `json:"note"`
}

type HoldRequestStatus struct {
	ResultCode string `json:"resultCode,omitempty"`
	NewEventID string `json:"newEventId,omitempty"`
	ResultAt   string `json:"resultAt,omitempty"`
	Retryable  bool   `json:"retryable"`
	ID         string `json:"requestId"`
	Action     string `json:"action"`
	State      string `json:"state"`
}
