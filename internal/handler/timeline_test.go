package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/DevOops-Team/Backend/internal/service"
)

type fakeTimeline struct {
	JobService
	err error
}

func (f fakeTimeline) Timeline(context.Context, string) ([]model.TimelineEntry, error) {
	step := int64(22200)
	return []model.TimelineEntry{{Time: time.Date(2026, 12, 7, 2, 0, 42, 0, time.UTC), Generation: 2,
		Kind: model.TimelineResumed, Cluster: "eks-a", FromStep: &step}}, f.err
}

func TestJobTimelineRoute(t *testing.T) {
	get := func(jobs JobService) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		newRouter(jobs).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/jobs/0b7d5262/timeline", nil))
		return rec
	}
	rec := get(fakeTimeline{})
	want := `[{"time":"2026-12-07T02:00:42Z","generation":2,"kind":"resumed","cluster":"eks-a","fromStep":22200}]`
	if rec.Code != http.StatusOK || rec.Body.String() != want {
		t.Errorf("GET timeline = %d %s", rec.Code, rec.Body)
	}
	if rec := get(fakeTimeline{err: &service.Error{Kind: service.KindUpstream, Msg: "job timeline"}}); rec.Code != http.StatusBadGateway {
		t.Errorf("db down = %d", rec.Code)
	}
}
