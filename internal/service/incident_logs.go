package service

import (
	"context"
	"strings"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
)

type IncidentLogReader interface {
	TrainingLogs(ctx context.Context, jobID string, generation int, cluster string, start, end time.Time) ([]model.IncidentLogLine, error)
}

func (s *JobService) AdminIncidentLogs(ctx context.Context, id string) (model.IncidentLogs, error) {
	result := model.IncidentLogs{Status: "disabled", Lines: []model.IncidentLogLine{}}
	if id == "" || len(id) > 256 || strings.ContainsAny(id, "\r\n") {
		return result, invalid("invalid incident id")
	}
	if s.incidentLogs == nil {
		return result, nil
	}
	if s.records == nil {
		return result, &Error{Kind: KindUpstream, Msg: "incident data unavailable"}
	}
	events, err := s.records.Incidents(ctx, model.IncidentQuery{EventID: id, IncludeLifecycle: true, IncludeRaw: true, Limit: 1})
	if err != nil {
		return result, &Error{Kind: KindUpstream, Msg: "incident data unavailable", Err: err}
	}
	if len(events) == 0 {
		return result, notFound("incident not found")
	}
	event := events[0]
	result.Status = "not_applicable"
	if !validJobID.MatchString(event.JobID) || event.Generation == nil || *event.Generation < 1 || event.Time.IsZero() {
		return result, nil
	}
	generation, cluster := *event.Generation, event.Cluster
	completed := event.Type == "recovery.completed" || event.Type == "recovery.decided" &&
		(event.RecoveryState == "RECOVERED" || event.RecoveryState == "COMPLETED" ||
			event.Phase == "RECOVERED" || event.Phase == "COMPLETED")
	if completed {
		// The result envelope can carry the failed execution's cluster.
		cluster = ""
		if event.Placement != nil {
			cluster, generation = event.Placement.Cluster, event.Placement.Generation
		}
	} else if event.Placement != nil && event.Placement.Generation == generation {
		cluster = event.Placement.Cluster
	}
	switch cluster {
	case "eks-a", "eks-b", "eks-c":
	case "":
		if !completed {
			return result, nil
		}
	default:
		return result, nil
	}
	result.Start, result.End = event.Time.Add(-5*time.Minute), event.Time.Add(5*time.Minute)
	lines, err := s.incidentLogs.TrainingLogs(ctx, event.JobID, generation, cluster, result.Start, result.End)
	if err != nil {
		return result, &Error{Kind: KindUpstream, Msg: "training logs unavailable", Err: err}
	}
	result.Status = "available"
	result.Lines = append(result.Lines, lines...)
	return result, nil
}
