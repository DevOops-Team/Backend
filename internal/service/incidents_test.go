package service

import (
	"context"
	"testing"

	"github.com/DevOops-Team/Backend/internal/model"
)

type incidentRecords struct {
	fakeRecords
	got *model.IncidentQuery
}

func (r incidentRecords) Incidents(_ context.Context, q model.IncidentQuery) ([]model.IncidentEvent, error) {
	*r.got = q
	return []model.IncidentEvent{}, nil
}
func TestTrainingIncidentsAlwaysUsesUserOriginAndJobScope(t *testing.T) {
	var got model.IncidentQuery
	s := NewJobService(Config{}, Deps{Records: incidentRecords{got: &got}})
	page, err := s.TrainingIncidents(t.Context(), "abc123", "")
	if err != nil || got.JobID != "abc123" || got.Origin != "user" || got.IncludeLifecycle || page.Items == nil {
		t.Fatalf("query %+v page %+v error %v", got, page, err)
	}
	if _, err = s.TrainingIncidents(t.Context(), "../other", ""); kindOf(err) != KindInvalid {
		t.Fatal(err)
	}
	if _, err = s.AdminIncidents(t.Context(), model.IncidentQuery{Cursor: "not-a-cursor"}); kindOf(err) != KindInvalid {
		t.Fatal(err)
	}
}
