package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/DevOops-Team/Backend/internal/service"
)

type gpuService struct {
	JobService
	err error
}

func (f gpuService) AdminGPU(context.Context) (model.GPUOverview, error) {
	return model.GPUOverview{Cluster: "onprem-manager", MetricsStatus: "no_data", Nodes: []model.GPUNode{}, Devices: []model.GPUDevice{}}, f.err
}
func TestAdminGPUHTTPResponseAndUnavailableKubernetes(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status int
	}{{nil, 200}, {&service.Error{Kind: service.KindUpstream, Msg: "GPU inventory unavailable"}, 502}} {
		rec := httptest.NewRecorder()
		NewRouter(gpuService{err: tc.err}, "").ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/admin/gpus", nil))
		if rec.Code != tc.status {
			t.Fatalf("%d %s", rec.Code, rec.Body.String())
		}
		if tc.err == nil && !strings.Contains(rec.Body.String(), `"nodes":[]`) {
			t.Fatal(rec.Body.String())
		}
	}
}
