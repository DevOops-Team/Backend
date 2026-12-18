package model

import (
	"encoding/json"
	"time"
)

// Strategy titles every failure-judgment flag carries in production (ADR-55 2절). The Admin page finds the
// strategies by these titles and refuses to change a flag that does not have exactly these two.
const (
	StrategyTestLabel = "시험 라벨" // flexibleRollout 100%, constraint ffTest IN [test names]
	StrategyRollout   = "운영 비율" // flexibleRollout N%, stickiness jobId, no constraint
)

// UnleashFlag is one recovery.* flag as the Admin API returns it (production only).
type UnleashFlag struct {
	Key         string
	Description string
	CreatedAt   time.Time
	Enabled     bool
	Strategies  []UnleashStrategy
}

// UnleashStrategy mirrors Unleash's strategy body: an update sends it back whole.
type UnleashStrategy struct {
	ID          string              `json:"id,omitempty"`
	Name        string              `json:"name"`
	Title       string              `json:"title,omitempty"`
	Disabled    bool                `json:"disabled"`
	Parameters  map[string]string   `json:"parameters"`
	Constraints []UnleashConstraint `json:"constraints"`
	Segments    []int               `json:"segments"`
	Variants    json.RawMessage     `json:"variants,omitempty"`
	SortOrder   int                 `json:"sortOrder"`
}

type UnleashConstraint struct {
	ContextName     string   `json:"contextName"`
	Operator        string   `json:"operator"`
	Values          []string `json:"values,omitempty"`
	Value           string   `json:"value,omitempty"`
	Inverted        bool     `json:"inverted,omitempty"`
	CaseInsensitive bool     `json:"caseInsensitive,omitempty"`
}

// FlagEvent is one change in Unleash's event log (who · when · what).
type FlagEvent struct {
	Type string    `json:"type"`
	By   string    `json:"by"`
	At   time.Time `json:"at"`
}

// AdminRecoveryCriteria is GET /api/admin/recovery-criteria.
type AdminRecoveryCriteria struct {
	// Status: available · disabled (no Unleash admin token configured)
	Status     string           `json:"status"`
	UnleashURL string           `json:"unleashUrl,omitempty"` // Unleash screen, for what this page does not cover
	Criteria   []AdminCriterion `json:"criteria"`
}

// AdminCriterion is one failure-judgment criterion on the Admin page.
type AdminCriterion struct {
	Key       string `json:"key"`
	Title     string `json:"title,omitempty"`
	Baseline  string `json:"baseline,omitempty"`
	Candidate string `json:"candidate,omitempty"`
	// State: ok · misconfigured (strategies are not ADR-55's two; change it in Unleash) · missing_flag (the settings
	// describe it but Unleash has no flag: everything runs baseline) · missing_text (a flag without settings text)
	State     string      `json:"state"`
	Problem   string      `json:"problem,omitempty"`
	Enabled   bool        `json:"enabled"`
	TestNames []string    `json:"testNames"`
	Rollout   int         `json:"rollout"` // % of ordinary jobs on the candidate
	CreatedAt *time.Time  `json:"createdAt,omitempty"`
	ExpiresAt *time.Time  `json:"expiresAt,omitempty"` // createdAt + 40 days (ADR-55 6절)
	Events    []FlagEvent `json:"events"`
}

// CriterionUpdate is PATCH /api/admin/recovery-criteria/{key}: only the given fields change.
type CriterionUpdate struct {
	Enabled   *bool     `json:"enabled,omitempty"`
	TestNames *[]string `json:"testNames,omitempty"`
	Rollout   *int      `json:"rollout,omitempty"`
}
