package handler

import (
	"bytes"
	"context"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/DevOops-Team/Backend/internal/service"
)

type fakeSubmit struct {
	JobService
	spec *model.SubmitSpec
}

func (f *fakeSubmit) Submit(_ context.Context, spec model.SubmitSpec, _ service.UploadSource) (model.CreatedJob, error) {
	f.spec = &spec
	return model.CreatedJob{}, nil
}

func submitBody(t *testing.T, spec string) (*bytes.Buffer, string) {
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	part, err := w.CreateFormField("spec")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = part.Write([]byte(spec))
	_ = w.Close()
	return &buf, w.FormDataContentType()
}

// ADR-55: only the 잡 투입기 (in-cluster, no proxy headers) may put a job into a failure-judgment test.
func TestSubmitTakesTheTestLabelOnlyFromInClusterCallers(t *testing.T) {
	for _, c := range []struct {
		name   string
		header string
		want   int
	}{
		{"in-cluster", "", http.StatusCreated},
		{"through Traefik", "X-Forwarded-For", http.StatusBadRequest},
		{"through a proxy", "X-Real-Ip", http.StatusBadRequest},
	} {
		t.Run(c.name, func(t *testing.T) {
			jobs := &fakeSubmit{}
			body, ctype := submitBody(t, `{"gpus":1,"ff_test":"straggler-v2"}`)
			req := httptest.NewRequest(http.MethodPost, "/api/jobs", body)
			req.Header.Set("Content-Type", ctype)
			if c.header != "" {
				req.Header.Set(c.header, "203.0.113.7")
			}
			rec := httptest.NewRecorder()
			newRouter(jobs).ServeHTTP(rec, req)
			if rec.Code != c.want {
				t.Fatalf("status %d, want %d: %s", rec.Code, c.want, rec.Body)
			}
			if c.want == http.StatusCreated && (jobs.spec == nil || jobs.spec.FFTest != "straggler-v2") {
				t.Errorf("spec = %+v, want ff_test passed to the service", jobs.spec)
			}
			if c.want != http.StatusCreated && jobs.spec != nil {
				t.Error("a web request with ff_test must not reach the service")
			}
		})
	}
	// Web submissions without the label are untouched.
	jobs := &fakeSubmit{}
	body, ctype := submitBody(t, `{"gpus":1}`)
	req := httptest.NewRequest(http.MethodPost, "/api/jobs", body)
	req.Header.Set("Content-Type", ctype)
	req.Header.Set("X-Forwarded-For", "203.0.113.7")
	rec := httptest.NewRecorder()
	newRouter(jobs).ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("ordinary web submission status %d: %s", rec.Code, rec.Body)
	}
}
