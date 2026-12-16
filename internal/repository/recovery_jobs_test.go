package repository

import (
	"fmt"
	"testing"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
)

func TestRecoveryJobsCountAndPageByJob(t *testing.T) {
	now := time.Now()
	firstGen, secondGen := 1, 2
	events := make([]model.IncidentEvent, 0, 202)
	for i := range 101 {
		job := fmt.Sprintf("job%03d", i)
		at := now.Add(-time.Duration(i) * time.Minute)
		events = append(events,
			model.IncidentEvent{ID: job + "-fault", JobID: job, Type: "fault.detected", Time: at, Cluster: "eks-a", Category: "gpu", Generation: &firstGen},
			model.IncidentEvent{ID: job + "-hold", JobID: job, Type: "recovery.held", Time: at.Add(time.Second), Cluster: "eks-b", Generation: &secondGen},
		)
	}
	repo := &JobRecords{recoveryGroups: groupRecoveryIncidents(events), recoveryUntil: now.Add(time.Minute)}
	query := model.RecoveryJobQuery{Cause: "gpu", Cluster: "eks-a"}
	counts, err := repo.RecoveryCounts(t.Context(), query)
	if err != nil || counts.Counts["all"] != 101 || counts.Counts["attention"] != 101 {
		t.Fatalf("counts %+v: %v", counts, err)
	}
	first, err := repo.RecoveryJobs(t.Context(), query)
	if err != nil || len(first.Jobs) != 100 || first.Jobs[0].JobID != "job000" || first.Jobs[0].Current.Type != "recovery.held" {
		t.Fatalf("first batch length %d: %v", len(first.Jobs), err)
	}
	query.Offset = 100
	next, err := repo.RecoveryJobs(t.Context(), query)
	if err != nil || len(next.Jobs) != 1 || next.Jobs[0].JobID != "job100" {
		t.Fatalf("next batch %+v: %v", next, err)
	}
}
