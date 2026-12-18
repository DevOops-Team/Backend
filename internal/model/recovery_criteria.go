package model

// Failure-judgment criteria of the recovery controller (ADR-55). Each Unleash flag recovery.<name> picks, per job,
// the current criterion (baseline) or the new one (candidate): by the test label devoops/ff-test or by a
// percentage of jobs (stickiness jobId).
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

// CriterionAssignment is one flag for one job. Title · Baseline · Candidate are the screen texts from the
// settings recovery_criteria (empty for a flag the settings do not describe yet).
type CriterionAssignment struct {
	Key       string `json:"key"`
	Assigned  string `json:"assigned"` // baseline · candidate
	Title     string `json:"title,omitempty"`
	Baseline  string `json:"baseline,omitempty"`
	Candidate string `json:"candidate,omitempty"`
}

// CriteriaUse is what the recovery controller froze in its recovery record: flag key → baseline · candidate.
type CriteriaUse struct {
	RecoveryID string            `json:"recoveryId"`
	Criteria   map[string]string `json:"criteria"`
}
