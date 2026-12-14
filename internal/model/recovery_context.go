package model

// RecoveryContext is diagnostic evidence only. It never grants permission to resume.
// CurrentOwner is observed now; RelatedRecovery is an explicit persisted link, not an inferred owner.
type RecoveryContext struct {
	ObservedAt         string             `json:"observedAt"`
	CurrentOwnerID     string             `json:"currentOwnerId,omitempty"`
	CurrentOwnerStatus string             `json:"currentOwnerStatus"`
	CurrentOwner       *RecoveryReference `json:"currentOwner,omitempty"`
	RelatedStatus      string             `json:"relatedStatus"`
	RelatedRecoveryID  string             `json:"relatedRecoveryId,omitempty"`
	RelatedRecovery    *RecoveryReference `json:"relatedRecovery,omitempty"`
	LinkSource         string             `json:"linkSource,omitempty"`
}

type RecoveryReference struct {
	ID                string `json:"id"`
	JobID             string `json:"jobId"`
	SourceEventID     string `json:"sourceEventId"`
	SourceCategory    string `json:"sourceCategory,omitempty"`
	Source            string `json:"source,omitempty"`
	State             string `json:"state,omitempty"`
	Stage             string `json:"stage,omitempty"`
	Reason            string `json:"reason,omitempty"`
	RelocationRequest string `json:"relocationRequest,omitempty"`
	SourceGeneration  int    `json:"sourceGeneration"`
	Generation        int    `json:"generation"`
	Cluster           string `json:"cluster,omitempty"`
}
