package service

import (
	"context"
	"encoding/json"
	"errors"
	"sort"

	"github.com/DevOops-Team/Backend/internal/model"
)

// CriteriaFlags evaluates the recovery controller's failure-judgment flags for a job (Unleash, ADR-55).
// ok is false while Unleash has not answered: the recovery controller then decides baseline.
type CriteriaFlags interface {
	Assign(jobID, testName string) ([]model.CriterionAssignment, bool)
}

// CriteriaRecords reads which criteria the job's last recovery froze (recovery table, read-only).
// status: available · not_recorded · no_recovery · unavailable.
type CriteriaRecords interface {
	LastRecoveryCriteria(ctx context.Context, jobID string) (*model.CriteriaUse, string)
}

// RecoveryCriteria tells the job screen which failure-judgment criterion each flag gives this job now and which
// ones its last recovery used (ADR-55). The test name comes from the submitted original (code/<id>/jobset.json),
// the same label the recovery controller registered from job.submitted.
func (s *JobService) RecoveryCriteria(ctx context.Context, id string) (model.RecoveryCriteria, error) {
	if !validJobID.MatchString(id) {
		return model.RecoveryCriteria{}, invalid("invalid job id")
	}
	data, _, err := s.objects.Get(ctx, s.jobsetKey(id), maxMetadataBytes)
	if errors.Is(err, model.ErrNotFound) {
		return model.RecoveryCriteria{}, notFound("job not found")
	}
	if err != nil {
		return model.RecoveryCriteria{}, upstream("read jobset.json", err)
	}
	var orig struct {
		Metadata struct {
			Labels map[string]string `json:"labels"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(data, &orig); err != nil {
		return model.RecoveryCriteria{}, upstream("parse jobset.json", err)
	}
	out := model.RecoveryCriteria{JobID: id, TestName: orig.Metadata.Labels[model.FFTestLabel],
		FlagStatus: "disabled", LastRecoveryStatus: "unavailable"}

	var flags []model.CriterionAssignment
	if s.criteriaFlags != nil {
		assigned, ok := s.criteriaFlags.Assign(id, out.TestName)
		if ok {
			out.FlagStatus, flags = "available", assigned
		} else {
			out.FlagStatus = "unavailable"
		}
	}
	if out.FlagStatus != "available" { // the recovery controller falls back to baseline for every flag
		for key := range s.cfg.Settings.RecoveryCriteria {
			flags = append(flags, model.CriterionAssignment{Key: key, Assigned: model.CriterionBaseline})
		}
		sort.Slice(flags, func(i, j int) bool { return flags[i].Key < flags[j].Key })
	}
	for i := range flags {
		if text, ok := s.cfg.Settings.RecoveryCriteria[flags[i].Key]; ok {
			flags[i].Title, flags[i].Options = text.Title, options(text)
			if o, ok := text.Option(model.CriterionBaseline); ok {
				flags[i].Baseline = o.Text
			}
			if o, ok := text.Option(model.CriterionCandidate); ok {
				flags[i].Candidate = o.Text
			}
		}
	}
	out.Flags = flags
	if out.Flags == nil {
		out.Flags = []model.CriterionAssignment{}
	}
	if s.criteriaRecords != nil {
		out.LastRecovery, out.LastRecoveryStatus = s.criteriaRecords.LastRecoveryCriteria(ctx, id)
	}
	return out, nil
}
