package service

import (
	"context"
	"testing"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
)

type incidentLogTestRecords struct {
	fakeRecords
	event model.IncidentEvent
	got   *model.IncidentQuery
}

func (r incidentLogTestRecords) Incidents(_ context.Context, query model.IncidentQuery) ([]model.IncidentEvent, error) {
	*r.got = query
	return []model.IncidentEvent{r.event}, nil
}

type incidentLogFunc func(context.Context, string, int, string, time.Time, time.Time) ([]model.IncidentLogLine, error)

func (f incidentLogFunc) TrainingLogs(ctx context.Context, job string, generation int, cluster string, start, end time.Time) ([]model.IncidentLogLine, error) {
	return f(ctx, job, generation, cluster, start, end)
}

func TestRecoveredIncidentLogsUseVerifiedTargetPlacement(t *testing.T) {
	at := time.Date(2026, 12, 16, 2, 4, 32, 0, time.UTC)
	generation := 2
	var query model.IncidentQuery
	event := model.IncidentEvent{ID: "failure:result", JobID: "abc123", Generation: &generation, Time: at,
		Type: "recovery.decided", Phase: "RECOVERED", Cluster: "eks-b",
		Placement: &model.IncidentPlacement{Cluster: "eks-a", Generation: 2}}
	service := NewJobService(Config{}, Deps{
		Records: incidentLogTestRecords{event: event, got: &query},
		IncidentLogs: incidentLogFunc(func(_ context.Context, job string, gen int, cluster string, start, end time.Time) ([]model.IncidentLogLine, error) {
			if job != "abc123" || gen != 2 || cluster != "eks-a" ||
				!start.Equal(at.Add(-5*time.Minute)) || !end.Equal(at.Add(5*time.Minute)) {
				t.Fatalf("wrong run: %s/%d/%s between %v and %v", job, gen, cluster, start, end)
			}
			return []model.IncidentLogLine{{Message: "restored"}}, nil
		}),
	})
	logs, err := service.AdminIncidentLogs(t.Context(), event.ID)
	if err != nil || logs.Status != "available" || len(logs.Lines) != 1 || query.EventID != event.ID || query.Limit != 1 {
		t.Fatalf("query=%+v logs=%+v error=%v", query, logs, err)
	}
}
