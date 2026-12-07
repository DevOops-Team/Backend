package repository

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
)

// fakeMimir answers query_range by metric name: train_current_step · train_loss_avg · avg_over_time(train_loss).
func fakeMimir(t *testing.T, series map[string][][2]float64, seen *[]string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/query_range" {
			t.Errorf("path %s", r.URL.Path)
		}
		q := r.URL.Query().Get("query")
		if seen != nil {
			*seen = append(*seen, q+" step="+r.URL.Query().Get("step"))
		}
		key := ""
		switch {
		case strings.Contains(q, "train_current_step"):
			key = "step"
		case strings.Contains(q, "train_loss_avg"):
			key = "avg"
		case strings.Contains(q, "avg_over_time(train_loss"):
			key = "scrape"
		}
		result := []map[string]any{}
		if values := series[key]; len(values) > 0 {
			vs := [][]any{}
			for _, v := range values {
				vs = append(vs, []any{v[0], jsonNumber(v[1])})
			}
			result = append(result, map[string]any{"metric": map[string]string{}, "values": vs})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": result}})
	}))
}

// Prometheus는 값을 문자열로 준다 ("9.25").
func jsonNumber(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }

func TestLossGenerationJoinsStepAndAverageByTime(t *testing.T) {
	var seen []string
	srv := fakeMimir(t, map[string][][2]float64{
		"step": {{130, 30}, {100, 10}, {115, 20}},
		"avg":  {{100, 9.5}, {115, 9.25}, {130, 9}},
	}, &seen)
	defer srv.Close()

	got, source, err := NewLossMetrics(srv.URL+"/").Generation(context.Background(), "0b7d5262", 2, time.Unix(100, 0), time.Unix(130, 0))
	if err != nil {
		t.Fatal(err)
	}
	want := []model.LossPoint{{Step: 10, Loss: 9.5}, {Step: 20, Loss: 9.25}, {Step: 30, Loss: 9}}
	if source != model.LossSourceStepAverage || !equalPoints(got, want) {
		t.Fatalf("got %s %+v", source, got)
	}
	if len(seen) != 2 { // train_loss_avg가 있으면 5분 평균은 안 읽는다
		t.Fatalf("queries %q", seen)
	}
	for _, q := range seen {
		if !strings.Contains(q, `{job_id="0b7d5262",generation="2"}`) || !strings.HasSuffix(q, "step=15") {
			t.Fatalf("query %q", q)
		}
	}
}

// 예전 trainer 이미지(train_loss_avg 없음)는 수집한 train_loss의 5분 평균으로 그린다.
func TestLossGenerationFallsBackToScrapeAverage(t *testing.T) {
	srv := fakeMimir(t, map[string][][2]float64{
		"step":   {{100, 10}, {115, 20}, {130, 0}},
		"scrape": {{100, 11}, {115, 10.5}, {130, 10}},
	}, nil)
	defer srv.Close()

	got, source, err := NewLossMetrics(srv.URL).Generation(context.Background(), "0b7d5262", 1, time.Unix(100, 0), time.Unix(130, 0))
	if err != nil {
		t.Fatal(err)
	}
	if source != model.LossSourceTimeAverage || !equalPoints(got, []model.LossPoint{{Step: 10, Loss: 11}, {Step: 20, Loss: 10.5}}) {
		t.Fatalf("got %s %+v", source, got)
	}
}

func TestLossGenerationWithoutEndpointOrSamplesIsNone(t *testing.T) {
	if got, source, err := NewLossMetrics("").Generation(context.Background(), "a1", 1, time.Unix(100, 0), time.Unix(200, 0)); err != nil || source != model.LossSourceNone || len(got) != 0 {
		t.Fatalf("no endpoint: %s %+v %v", source, got, err)
	}
	srv := fakeMimir(t, nil, nil)
	defer srv.Close()
	if got, source, err := NewLossMetrics(srv.URL).Generation(context.Background(), "a1", 1, time.Unix(100, 0), time.Unix(200, 0)); err != nil || source != model.LossSourceNone || len(got) != 0 {
		t.Fatalf("no samples: %s %+v %v", source, got, err)
	}
}

func TestLossGenerationResolutionKeepsAtMost600Points(t *testing.T) {
	var seen []string
	srv := fakeMimir(t, nil, &seen)
	defer srv.Close()

	start := time.Unix(0, 0)
	if _, _, err := NewLossMetrics(srv.URL).Generation(context.Background(), "a1", 1, start, start.Add(10*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(seen[0], "step=60") { // 10h / 600 = 60s
		t.Fatalf("query %q", seen[0])
	}
}

func TestLossGenerationUpstreamError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadGateway) }))
	defer srv.Close()
	if _, _, err := NewLossMetrics(srv.URL).Generation(context.Background(), "a1", 1, time.Unix(0, 0), time.Unix(60, 0)); err == nil {
		t.Fatal("want error")
	}
}

func equalPoints(a, b []model.LossPoint) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
