package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
)

const incidentLogLimit = 100

type IncidentLogs struct {
	endpoint url.URL
	client   http.Client
}

func NewIncidentLogs(base string) (*IncidentLogs, error) {
	u, err := url.Parse(base)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") ||
		u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("invalid LOKI_URL")
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/loki/api/v1/query_range"
	u.RawPath = ""
	return &IncidentLogs{endpoint: *u, client: http.Client{
		Timeout:       5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (r *IncidentLogs) TrainingLogs(ctx context.Context, jobID string, generation int, cluster string, start, end time.Time) ([]model.IncidentLogLine, error) {
	podPrefix := fmt.Sprintf("job-%s-g%04d-", jobID, generation)
	clusterSelector := `k8s_cluster_name=~"eks-(a|b|c)"`
	if cluster != "" {
		clusterSelector = "k8s_cluster_name=" + strconv.Quote(cluster)
	}
	query := fmt.Sprintf(`{%s,k8s_namespace_name="training",k8s_pod_name=~%q,k8s_container_name=~"trainer|ckpt-init|ckpt-sidecar"}`,
		clusterSelector, regexp.QuoteMeta(podPrefix)+".+")
	u := r.endpoint
	u.RawQuery = url.Values{
		"query": {query}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)},
		"limit": {strconv.Itoa(incidentLogLimit)}, "direction": {"backward"},
	}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected response from Loki: HTTP %d", resp.StatusCode)
	}
	var payload struct {
		Status string
		Data   struct {
			ResultType string
			Result     []struct {
				Stream map[string]string
				Values [][]json.RawMessage
			}
		}
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&payload); err != nil {
		return nil, err
	}
	if payload.Status != "success" || payload.Data.ResultType != "streams" {
		return nil, fmt.Errorf("unexpected Loki log response")
	}
	var lines []model.IncidentLogLine
	for _, stream := range payload.Data.Result {
		labels := stream.Stream
		pod, container, actualCluster := labels["k8s_pod_name"], labels["k8s_container_name"], labels["k8s_cluster_name"]
		if labels["k8s_namespace_name"] != "training" || !strings.HasPrefix(pod, podPrefix) ||
			!slices.Contains([]string{"trainer", "ckpt-init", "ckpt-sidecar"}, container) ||
			!slices.Contains([]string{"eks-a", "eks-b", "eks-c"}, actualCluster) || (cluster != "" && actualCluster != cluster) {
			continue
		}
		for _, value := range stream.Values {
			var timestamp, message string
			if len(value) < 2 || json.Unmarshal(value[0], &timestamp) != nil || json.Unmarshal(value[1], &message) != nil {
				continue
			}
			nanos, err := strconv.ParseInt(timestamp, 10, 64)
			at := time.Unix(0, nanos).UTC()
			if err == nil && !at.Before(start) && !at.After(end) {
				lines = append(lines, model.IncidentLogLine{Time: at, Cluster: actualCluster, Pod: pod, Container: container, Message: message})
			}
		}
	}
	slices.SortStableFunc(lines, func(a, b model.IncidentLogLine) int { return b.Time.Compare(a.Time) })
	return lines[:min(len(lines), incidentLogLimit)], nil
}
