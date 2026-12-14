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

type rawIncidentRecords struct {
	fakeRecords
	got *model.IncidentQuery
}

func (r rawIncidentRecords) Incidents(_ context.Context, q model.IncidentQuery) ([]model.IncidentEvent, error) {
	*r.got = q
	return []model.IncidentEvent{{ID: "event", Raw: []byte(`{"log_line":"operator detail"}`), InitDetail: []byte(`{"error":"AccessDenied"}`), InitReason: "download_failed", Placement: &model.IncidentPlacement{Cluster: "eks-a"}, RawStatus: "available", RawSourceEventID: "source"}}, nil
}
func TestRawOnlyReturnedThroughAdminService(t *testing.T) {
	var got model.IncidentQuery
	s := NewJobService(Config{}, Deps{Records: rawIncidentRecords{got: &got}})
	page, err := s.TrainingIncidents(t.Context(), "abc123", "")
	if err != nil {
		t.Fatal(err)
	}
	if page.Items[0].Placement != nil || got.IncludeRaw || len(page.Items[0].Raw) != 0 || len(page.Items[0].InitDetail) != 0 || page.Items[0].RawStatus != "" || page.Items[0].InitReason != "" {
		t.Fatal(page)
	}
	page, err = s.AdminIncidents(t.Context(), model.IncidentQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if !got.IncludeRaw || len(page.Items[0].Raw) == 0 || page.Items[0].RawStatus != "available" {
		t.Fatal(page)
	}
}

func TestAdminGlobalLifecycleHistoryDoesNotRequireAJobFilter(t *testing.T) {
	var got model.IncidentQuery
	s := NewJobService(Config{}, Deps{Records: incidentRecords{got: &got}})
	page, err := s.AdminIncidents(t.Context(), model.IncidentQuery{IncludeLifecycle: true})
	if err != nil || !got.IncludeLifecycle || !got.IncludeRaw || got.JobID != "" || got.RecoveryID != "" || got.Limit != incidentPageSize+1 || page.Items == nil {
		t.Fatalf("query %+v page %+v error %v", got, page, err)
	}
}
