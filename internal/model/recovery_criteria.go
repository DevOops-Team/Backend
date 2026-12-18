package model

// Failure-judgment criteria of the recovery controller (ADR-55). Each Unleash flag recovery.<name> picks, per job,
// one of its named criteria (the variant name, GPU-439) or the current one (baseline): by the test label
// devoops/ff-test or by a percentage of jobs (stickiness jobId). candidate is what a strategy without variants
// (flags made before GPU-439) means.
const (
	CriterionBaseline  = "baseline"
	CriterionCandidate = "candidate"
)

// RecoveryCriteria is GET /api/jobs/{id}/recovery-criteria: which criterion a fault would use now
// (flags) and which one the last recovery actually used (lastRecovery). When they differ, lastRecovery is
// what happened.
type RecoveryCriteria struct {
	JobID    string `json:"jobId"`
	TestName string `json:"testName,omitempty"` // JobSet label devoops/ff-test
	// FlagStatus: available · unavailable (Unleash not answering: the recovery controller decides baseline,
	// flags lists the configured criteria as baseline) · disabled (no Unleash configured)
	FlagStatus string                `json:"flagStatus"`
	Flags      []CriterionAssignment `json:"flags"`
	// LastRecoveryStatus: available · not_recorded (the recovery predates ADR-55) · no_recovery · unavailable
	LastRecoveryStatus string       `json:"lastRecoveryStatus"`
	LastRecovery       *CriteriaUse `json:"lastRecovery,omitempty"`
}

// CriterionAssignment is one flag for one job. Title · Options are the screen texts from the settings
// recovery_criteria (empty for a flag the settings do not describe yet). Baseline · Candidate repeat the texts
// of those two criteria for screens made before GPU-439.
type CriterionAssignment struct {
	Key       string            `json:"key"`
	Assigned  string            `json:"assigned"` // criterion name: baseline · candidate · …
	Title     string            `json:"title,omitempty"`
	Options   []CriterionOption `json:"options,omitempty"`
	Baseline  string            `json:"baseline,omitempty"`
	Candidate string            `json:"candidate,omitempty"`
}

// CriteriaUse is what the recovery controller froze in its recovery record: flag key → criterion name.
type CriteriaUse struct {
	RecoveryID string            `json:"recoveryId"`
	Criteria   map[string]string `json:"criteria"`
}
