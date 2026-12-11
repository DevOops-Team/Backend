package repository

import (
	"github.com/DevOops-Team/Backend/internal/model"
	"testing"
	"time"
)

func TestIncidentPlacementComparison(t *testing.T) {
	now := time.Now()
	generation := 1
	e := model.IncidentEvent{ID: "complete", Type: "recovery.completed", JobID: "j", Generation: &generation, RecoveryID: "fault", Cluster: "eks-a", Node: "old-fault-node", Time: now}
	old := incidentPlacement{ID: "before", Job: "j", Generation: 1, Time: now.Add(-time.Minute), Cluster: "eks-a", JobsetUID: "old", Nodes: []string{"node-a", "node-b"}}
	next := incidentPlacement{ID: "after", Job: "j", Generation: 2, Time: now.Add(-time.Second), Cluster: "eks-a", JobsetUID: "new", RecoveryID: "fault", Nodes: []string{"node-a", "node-c"}}
	p := placementComparison(e, []incidentPlacement{old, next})
	if p == nil || p.Nodes[0].Relation != "same_node_name" || p.Nodes[1].Relation != "different_node" || p.PreviousSourceEventID != "before" {
		t.Fatalf("unexpected: %#v", p)
	}
	p = placementComparison(e, []incidentPlacement{next})
	if p == nil || p.Nodes[0].Relation != "unknown" {
		t.Fatalf("missing old placement must be unknown: %#v", p)
	}
	changed := next
	changed.Cluster = "eks-b"
	if p = placementComparison(e, []incidentPlacement{old, changed}); p == nil || p.Nodes[0].Relation != "different_node" {
		t.Fatal("cluster move must be distinct")
	}
	wrong := next
	wrong.RecoveryID = "other"
	if placementComparison(e, []incidentPlacement{old, wrong}) != nil {
		t.Fatal("unrelated recovery linked")
	}
	wrong = next
	wrong.Time = now.Add(time.Minute)
	if placementComparison(e, []incidentPlacement{old, wrong}) != nil {
		t.Fatal("future placement linked")
	}
	wrong = next
	wrong.Job = "other"
	if placementComparison(e, []incidentPlacement{old, wrong}) != nil {
		t.Fatal("other job linked")
	}
	wrong = next
	wrong.Nodes = []string{"node-a", "node-a"}
	if placementComparison(e, []incidentPlacement{old, wrong}) != nil {
		t.Fatal("invalid placement accepted")
	}
	wrong = next
	wrong.JobsetUID = "conflicting"
	if placementComparison(e, []incidentPlacement{old, next, wrong}) != nil {
		t.Fatal("ambiguous execution accepted")
	}
	e.Type = "fault.detected"
	if placementComparison(e, []incidentPlacement{old, next}) != nil {
		t.Fatal("fault node treated as destination")
	}
}
