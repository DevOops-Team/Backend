package model

// ServiceStatus intentionally exposes no job IDs, error evidence or operator actions.
type ServiceStatus struct {
	State           string `json:"state"`
	Blocked         bool   `json:"blocked"`
	ProjectionFresh bool   `json:"projectionFresh"`
	ObservedAt      string `json:"observedAt"`
	Message         string `json:"message"`
}
