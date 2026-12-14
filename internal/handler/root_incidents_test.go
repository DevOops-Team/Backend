package handler

import (
	"context"
	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/DevOops-Team/Backend/internal/operator"
	"github.com/DevOops-Team/Backend/internal/service"
	"net/http/httptest"
	"testing"
)

type rootHistoryStore struct {
	operator.Store
	identity operator.Identity
}

func (s rootHistoryStore) Resolve(context.Context, string) (operator.Identity, error) {
	return s.identity, nil
}

type rootHistoryRecords struct {
	service.JobRecords
	query model.IncidentQuery
}

func (r *rootHistoryRecords) Incidents(_ context.Context, q model.IncidentQuery) ([]model.IncidentEvent, error) {
	r.query = q
	return []model.IncidentEvent{}, nil
}

func TestRootCanReadGlobalLifecycleHistoryThroughAuthenticatedRoute(t *testing.T) {
	records := &rootHistoryRecords{}
	jobs := service.NewJobService(service.Config{}, service.Deps{Records: records})
	auth := operator.Auth{Origin: "https://devoops.site", Secure: true, Store: rootHistoryStore{identity: operator.Identity{Username: "admin", Role: "operator", Permission: "all", IsRoot: true, Version: 1}}}
	router := NewRouterWithOperator(jobs, "https://devoops.site", HoldControl{}, auth)
	req := httptest.NewRequest("GET", "/api/admin/incidents?includeLifecycle=true", nil)
	authorize(req)
	out := httptest.NewRecorder()
	router.ServeHTTP(out, req)
	if out.Code != 200 || !records.query.IncludeLifecycle || !records.query.IncludeRaw || records.query.JobID != "" {
		t.Fatalf("status %d body %s query %+v", out.Code, out.Body, records.query)
	}
	req = httptest.NewRequest("GET", "/api/admin/incidents?includeLifecycle=true", nil)
	out = httptest.NewRecorder()
	router.ServeHTTP(out, req)
	if out.Code != 401 {
		t.Fatalf("anonymous admin access: %d", out.Code)
	}
}
