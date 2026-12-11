package repository

import (
	"encoding/json"
	"github.com/DevOops-Team/Backend/internal/model"
	"testing"
)

func TestRawIncidentScopeAndProvenance(t *testing.T) {
	source := incidentRaw{id: "source", job: "job", cluster: "eks-a", detail: json.RawMessage(`{"error":"AccessDenied","transient":false}`), reason: "download_failed"}
	e := model.IncidentEvent{ID: "result", RecoveryID: "source", InitFailureSourceEventID: "source", JobID: "job", Cluster: "eks-a"}
	applyIncidentRaw(&e, map[string]incidentRaw{"source": source})
	if e.RawStatus != "available" || e.RawSourceEventID != "source" || e.InitReason != "download_failed" {
		t.Fatal(e)
	}
	for _, wrong := range []incidentRaw{{id: "source", job: "other", cluster: "eks-a", detail: source.detail}, {id: "source", job: "job", cluster: "eks-b", detail: source.detail}} {
		e = model.IncidentEvent{ID: "result", RecoveryID: "source", InitFailureSourceEventID: "source", JobID: "job", Cluster: "eks-a"}
		applyIncidentRaw(&e, map[string]incidentRaw{"source": wrong})
		if e.RawStatus != "not_recorded" || len(e.InitDetail) != 0 {
			t.Fatal(e)
		}
	}
}

func TestControllerErrorDoesNotUseClassifierRaw(t *testing.T) {
	for _, reason := range []string{"operation_error", "api_attempts_exhausted", "operation error: CLAIMED (HTTPError)"} {
		e := model.IncidentEvent{ID: "result", Reason: reason, Raw: json.RawMessage(`{"log_line":"unrelated fault"}`)}
		applyIncidentRaw(&e, map[string]incidentRaw{"result": {id: "result", raw: json.RawMessage(`{"log_line":"fault"}`)}})
		if e.RawStatus != "not_applicable" || e.Raw != nil {
			t.Fatalf("controller error attached classifier raw: %+v", e)
		}
	}
}
