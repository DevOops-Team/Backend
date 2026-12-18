package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/DevOops-Team/Backend/internal/model"
)

type fakeCriteriaAdmin struct {
	JobService
	called bool
}

func (f *fakeCriteriaAdmin) UpdateRecoveryCriterion(context.Context, string, string, model.CriterionUpdate) (model.AdminCriterion, error) {
	f.called = true
	return model.AdminCriterion{}, nil
}
func (f *fakeCriteriaAdmin) AdminRecoveryCriteria(context.Context) (model.AdminRecoveryCriteria, error) {
	f.called = true
	return model.AdminRecoveryCriteria{}, nil
}

// GPU-438: changing a failure-judgment flag is an admin action; without an operator session nothing reaches Unleash.
func TestRecoveryCriteriaAdminNeedsAnOperator(t *testing.T) {
	for _, req := range []*http.Request{
		httptest.NewRequest(http.MethodGet, "/api/admin/recovery-criteria", nil),
		httptest.NewRequest(http.MethodPatch, "/api/admin/recovery-criteria/recovery.straggler_policy", strings.NewReader(`{"rollout":100}`)),
	} {
		jobs := &fakeCriteriaAdmin{}
		rec := httptest.NewRecorder()
		newRouter(jobs).ServeHTTP(rec, req)
		if rec.Code < 400 || jobs.called {
			t.Errorf("%s %s without operator: status %d, service called %v", req.Method, req.URL.Path, rec.Code, jobs.called)
		}
	}
}
