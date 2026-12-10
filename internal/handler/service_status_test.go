package handler

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/gin-gonic/gin"
)

type statusReader struct {
	status model.ServiceStatus
	err    error
}

func (s statusReader) ReadServiceStatus(context.Context) (model.ServiceStatus, error) {
	return s.status, s.err
}

func TestPublicServiceStatusDoesNotLeakDiagnosticsOrCacheFailures(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, tc := range []struct {
		name   string
		reader []ServiceStatusReader
		code   int
	}{
		{"active", []ServiceStatusReader{statusReader{status: model.ServiceStatus{State: "vpn_recovering", Blocked: true, Message: "복구 중"}}}, 200},
		{"unconfigured", nil, 503},
		{"db_error", []ServiceStatusReader{statusReader{err: errors.New("private SQL and credentials")}}, 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := gin.New()
			r.GET("/api/service-status", serviceStatus(tc.reader))
			w := httptest.NewRecorder()
			r.ServeHTTP(w, httptest.NewRequest("GET", "/api/service-status", nil))
			if w.Code != tc.code || w.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("%d %s", w.Code, w.Body.String())
			}
			if strings.Contains(w.Body.String(), "private") || strings.Contains(w.Body.String(), "jobId") {
				t.Fatal("private details exposed")
			}
		})
	}
}
