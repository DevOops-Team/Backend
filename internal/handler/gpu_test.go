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

func (f gpuService) AdminGPU(context.Context, string) (model.GPUOverview, error) {
	return model.GPUOverview{Cluster: "eks-a", MetricsStatus: "no_data", Nodes: []model.GPUNode{}, Devices: []model.GPUDevice{}}, f.err
}
func TestAdminGPUHTTPResponseAndUnavailableKubernetes(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status int
	}{{nil, 200}, {&service.Error{Kind: service.KindUpstream, Msg: "GPU inventory unavailable"}, 502}} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/admin/gpus", nil)
		authorize(req)
		NewRouterWithOperator(gpuService{err: tc.err}, "", HoldControl{}, testOperator()).ServeHTTP(rec, req)
		if rec.Code != tc.status {
			t.Fatalf("%d %s", rec.Code, rec.Body.String())
		}
		if tc.err == nil && !strings.Contains(rec.Body.String(), `"nodes":[]`) {
			t.Fatal(rec.Body.String())
		}
	}
}
