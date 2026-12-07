package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/DevOops-Team/Backend/internal/service"
)

type fakeLoss struct {
	JobService
	err error
}

func (f fakeLoss) Loss(context.Context, string) (model.LossHistory, error) {
	return model.LossHistory{Source: model.LossSourceStepAverage, Points: []model.LossPoint{{Step: 100, Loss: 9.5}}}, f.err
}

func TestJobLossRoute(t *testing.T) {
	get := func(jobs JobService) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		newRouter(jobs).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/jobs/0b7d5262/loss", nil))
		return rec
	}
	rec := get(fakeLoss{})
	if want := `{"source":"step_average","points":[{"step":100,"loss":9.5}]}`; rec.Code != http.StatusOK || rec.Body.String() != want {
		t.Errorf("GET loss = %d %s", rec.Code, rec.Body)
	}
	if rec := get(fakeLoss{err: &service.Error{Kind: service.KindUpstream, Msg: "loss metrics"}}); rec.Code != http.StatusBadGateway {
		t.Errorf("metrics down = %d", rec.Code)
	}
}
