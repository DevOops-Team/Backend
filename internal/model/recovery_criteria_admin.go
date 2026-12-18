package model

import (
	"encoding/json"
	"time"
)

// Strategy titles every failure-judgment flag carries in production (ADR-55 2절). The Admin page finds the
// strategies by these titles and refuses to change a flag that does not have exactly these two. Unleash checks
// them in this order: a test job inside 「시험 라벨」 gets its variants, everything else 「운영 비율」's.
const (
	StrategyTestLabel = "시험 라벨" // flexibleRollout N%, constraint ffTest IN [test names], variants = test criteria
	StrategyRollout   = "운영 비율" // flexibleRollout N%, stickiness jobId, no constraint, variants = production criteria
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
	Variants    []UnleashVariant    `json:"variants"`
	SortOrder   int                 `json:"sortOrder"`
}

// UnleashVariant is a strategy variant: the name is the criterion the recovery controller uses (GPU-439).
type UnleashVariant struct {
	Name       string          `json:"name"`
	Weight     int             `json:"weight"`
	WeightType string          `json:"weightType"`
	Stickiness string          `json:"stickiness"`
	Payload    json.RawMessage `json:"payload,omitempty"`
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

// CriterionOption is one criterion of a flag (settings recovery_criteria): name = Unleash variant name.
type CriterionOption struct {
	Name  string `json:"name"`
	Label string `json:"label"`
	Text  string `json:"text"`
}

// AdminRecoveryCriteria is GET /api/admin/recovery-criteria.
type AdminRecoveryCriteria struct {
	// Status: available · disabled (no Unleash admin token configured)
	Status     string           `json:"status"`
	UnleashURL string           `json:"unleashUrl,omitempty"` // Unleash screen, for what this page does not cover
	Criteria   []AdminCriterion `json:"criteria"`
}

// AdminCriterion is one failure-judgment flag on the Admin page.
type AdminCriterion struct {
	Key   string `json:"key"`
	Title string `json:"title,omitempty"`
	// Options are the criteria in screen order (if / else if / else); baseline is the fallback.
	Options []CriterionOption `json:"options"`
	// State: ok · misconfigured (strategies are not ADR-55's two; change it in Unleash) · missing_flag (the settings
	// describe it but Unleash has no flag: everything runs baseline) · missing_text (a flag without settings text)
	State      string      `json:"state"`
	Problem    string      `json:"problem,omitempty"`
	Enabled    bool        `json:"enabled"`
	Test       Audience    `json:"test"`       // 장애 테스트: jobs with a listed test label
	Production Audience    `json:"production"` // 실제 배포: every other job
	CreatedAt  *time.Time  `json:"createdAt,omitempty"`
	ExpiresAt  *time.Time  `json:"expiresAt,omitempty"` // createdAt + 40 days (ADR-55 6절)
	Events     []FlagEvent `json:"events"`
}

// Audience is one strategy: rollout % of its jobs get one of the selected criteria (1/n each), the rest baseline.
type Audience struct {
	Rollout   int      `json:"rollout"`
	Selected  []string `json:"selected"`
	TestNames []string `json:"testNames,omitempty"` // test only
}

// CriteriaApply is POST /api/admin/recovery-criteria/apply: the Admin page's 「적용」, every changed flag at once.
type CriteriaApply struct {
	Changes []CriterionChange `json:"changes"`
}

// CriterionChange changes one flag; only the given fields change.
type CriterionChange struct {
	Key        string          `json:"key"`
	Enabled    *bool           `json:"enabled,omitempty"`
	Test       *AudienceChange `json:"test,omitempty"`
	Production *AudienceChange `json:"production,omitempty"`
}

type AudienceChange struct {
	Rollout   *int      `json:"rollout,omitempty"`
	Selected  *[]string `json:"selected,omitempty"`
	TestNames *[]string `json:"testNames,omitempty"` // test only
}
