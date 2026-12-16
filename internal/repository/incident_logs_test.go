package repository

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"
)

func TestIncidentLogsQueriesOnlySelectedTrainingRun(t *testing.T) {
	event := time.Date(2026, 12, 16, 2, 4, 32, 0, time.UTC)
	start, end := event.Add(-5*time.Minute), event.Add(5*time.Minute)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.Method != "GET" || r.URL.Path != "/loki/api/v1/query_range" ||
			q.Get("query") != `{k8s_cluster_name="eks-a",k8s_namespace_name="training",k8s_pod_name=~"job-abc123-g0002-.+",k8s_container_name=~"trainer|ckpt-init|ckpt-sidecar"}` ||
			q.Get("start") != strconv.FormatInt(start.UnixNano(), 10) || q.Get("end") != strconv.FormatInt(end.UnixNano(), 10) || q.Get("limit") != "100" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL)
		}
		type stream struct {
			Stream map[string]string `json:"stream"`
			Values [][]string        `json:"values"`
		}
		result := []stream{}
		for _, pod := range []string{"job-abc123-g0001-workers-0", "job-abc123-g0002-workers-0"} {
			result = append(result, stream{
				Stream: map[string]string{"k8s_cluster_name": "eks-a", "k8s_namespace_name": "training", "k8s_container_name": "trainer", "k8s_pod_name": pod},
				Values: [][]string{{strconv.FormatInt(start.Add(-time.Second).UnixNano(), 10), "outside"},
					{strconv.FormatInt(event.UnixNano(), 10), "resumed training"}},
			})
		}
		if err := json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": "streams", "result": result}}); err != nil {
			t.Errorf("encode Loki response: %v", err)
		}
	}))
	defer server.Close()

	reader, err := NewIncidentLogs(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	lines, err := reader.TrainingLogs(t.Context(), "abc123", 2, "eks-a", start, end)
	if err != nil || len(lines) != 1 || lines[0].Message != "resumed training" || !lines[0].Time.Equal(event) {
		t.Fatalf("lines=%+v err=%v", lines, err)
	}
}
