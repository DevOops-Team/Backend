package model

const (
	HoldPlacement   = "recheck_placement"
	HoldFault       = "recheck_fault"
	HoldInit        = "recheck_init"
	HoldAfterRepair = "recheck_after_repair"
	HoldVPN         = "recheck_vpn"
)

type VPNRecheck struct {
	RequestID  string `json:"requestId"`
	Pending    bool   `json:"pending"`
	ExpiresAt  int64  `json:"expiresAt"`
	ResultCode string `json:"resultCode,omitempty"`
}

type HoldInterruption struct {
	Kind    string `json:"kind"`
	Blocked bool   `json:"blocked"`
}

type HoldStatus struct {
	RelatedEventID           string             `json:"relatedEventId,omitempty"`
	RecoveryContext          *RecoveryContext   `json:"recoveryContext,omitempty"`
	OperationError           *OperationError    `json:"operationError,omitempty"`
	InitFailureSourceEventID string             `json:"initFailureSourceEventId,omitempty"`
	InitFailureCode          string             `json:"initFailureCode,omitempty"`
	VPNRecheck               *VPNRecheck        `json:"vpnRecheck,omitempty"`
	ServiceInterruption      *HoldInterruption  `json:"serviceInterruption,omitempty"`
	StateVersion             int64              `json:"stateVersion"`
	ObservedAt               string             `json:"observedAt"`
	ProjectionFresh          bool               `json:"projectionFresh"`
	EventID                  string             `json:"sourceEventId"`
	JobID                    string             `json:"jobId"`
	Generation               int                `json:"generation"`
	Cluster                  string             `json:"cluster"`
	State                    string             `json:"state"`
	Stage                    string             `json:"stage"`
	ReasonCode               string             `json:"reasonCode"`
	BlockingEvidence         string             `json:"blockingEvidence,omitempty"`
	LastCheck                string             `json:"lastCheck,omitempty"`
	RelocationRequest        string             `json:"relocationRequest,omitempty"`
	RecordedAt               int                `json:"holdRecordedAt"`
	AvailableActions         []string           `json:"availableActions"`
	LatestRequest            *HoldRequestStatus `json:"latestRequest,omitempty"`
}

type HoldRequest struct {
	StateVersion int64  `json:"stateVersion"`
	ID           string `json:"requestId"`
	Action       string `json:"action"`
	Generation   int    `json:"generation"`
	RecordedAt   int    `json:"holdRecordedAt"`
	ReasonCode   string `json:"reasonCode"`
	Note         string `json:"note"`
}

type HoldRequestStatus struct {
	Handler    string `json:"handler"`
	Outcome    string `json:"outcome,omitempty"`
	ResultCode string `json:"resultCode,omitempty"`
	NewEventID string `json:"newEventId,omitempty"`
	ResultAt   string `json:"resultAt,omitempty"`
	Retryable  bool   `json:"retryable"`
	ID         string `json:"requestId"`
	Action     string `json:"action"`
	State      string `json:"state"`
	Message    string `json:"message,omitempty"`
}

type HoldProjectionRequest struct {
	Action        string            `json:"action"`
	Handler       string            `json:"handler"`
	SourceEventID string            `json:"sourceEventId"`
	JobID         string            `json:"jobId"`
	Cluster       string            `json:"cluster"`
	Actor         string            `json:"actor"`
	Generation    int               `json:"generation"`
	StateVersion  int64             `json:"stateVersion"`
	RecordedAt    int               `json:"holdRecordedAt"`
	ReasonCode    string            `json:"reasonCode"`
	Note          string            `json:"note"`
	ExpiresAt     int64             `json:"expiresAt"`
	Status        HoldRequestStatus `json:"status"`
}

// HoldHandler is the Data 023 action/handler contract. Unknown actions have no handler.
func HoldHandler(action string) string {
	switch action {
	case HoldAfterRepair, HoldVPN:
		return "controller"
	case HoldFault:
		return "classifier"
	default:
		return ""
	}
}
