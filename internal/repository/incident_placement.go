package repository

import (
	"context"
	"encoding/json"
	"github.com/DevOops-Team/Backend/internal/model"
	"time"
)

type incidentPlacement struct {
	ID, Job, Cluster, JobsetUID, RecoveryID string
	Generation                              int
	Time                                    time.Time
	Nodes                                   []string
}

func validPlacement(p incidentPlacement) bool {
	if p.Job == "" || p.Cluster == "" || p.JobsetUID == "" || p.Generation < 1 || len(p.Nodes) == 0 {
		return false
	}
	seen := map[string]bool{}
	for _, n := range p.Nodes {
		if n == "" || len(n) > 253 || seen[n] {
			return false
		}
		seen[n] = true
	}
	return true
}

func placementComparison(e model.IncidentEvent, placements []incidentPlacement) *model.IncidentPlacement {
	if e.JobID == "" || e.Generation == nil {
		return nil
	}
	// A fault's node is an old execution, never the target. Match the new
	// placement only by its explicit recovery ID (or its own placement event ID).
	var current *incidentPlacement
	for i := range placements {
		p := &placements[i]
		if !validPlacement(*p) || p.Job != e.JobID || p.Time.After(e.Time) {
			continue
		}
		own := e.Type == "job.placement" && p.ID == e.ID
		recovery := (e.Type == "recovery.completed" || e.Type == "recovery.decided") && p.RecoveryID != "" && (p.RecoveryID == e.RecoveryID || p.RecoveryID == e.SourceEventID)
		if !own && !recovery {
			continue
		}
		if p.Generation != *e.Generation && p.Generation != *e.Generation+1 {
			continue
		}
		if current != nil && (current.Generation != p.Generation || current.Cluster != p.Cluster || current.JobsetUID != p.JobsetUID) {
			return nil
		}
		if current == nil || p.Time.After(current.Time) {
			current = p
		}
	}
	if current == nil {
		return nil
	}
	result := &model.IncidentPlacement{Cluster: current.Cluster, Generation: current.Generation, SourceEventID: current.ID, Evidence: "node_name", Nodes: []model.IncidentPlacementNode{}}
	var prior *incidentPlacement
	for i := range placements {
		p := &placements[i]
		if !validPlacement(*p) || p.Job != current.Job || p.Generation != current.Generation-1 || p.Time.After(current.Time) {
			continue
		}
		if prior == nil || p.Time.After(prior.Time) {
			prior = p
		}
	}
	if prior != nil {
		result.PreviousCluster = prior.Cluster
		result.PreviousNodes = prior.Nodes
		result.PreviousSourceEventID = prior.ID
	}
	for _, name := range current.Nodes {
		relation := "unknown"
		if prior != nil {
			relation = "different_node"
			if prior.Cluster == current.Cluster {
				for _, old := range prior.Nodes {
					if name == old {
						relation = "same_node_name"
					}
				}
			}
		}
		result.Nodes = append(result.Nodes, model.IncidentPlacementNode{Name: name, Relation: relation})
	}
	return result
}

func (r *JobRecords) attachIncidentPlacements(ctx context.Context, events []model.IncidentEvent) {
	ids, jobs := []string{}, []string{}
	for _, e := range events {
		if e.Type == "job.placement" || e.Type == "recovery.completed" || e.Type == "recovery.decided" {
			jobs = append(jobs, e.JobID)
			ids = append(ids, e.ID, e.RecoveryID, e.SourceEventID)
		}
	}
	if len(jobs) == 0 {
		return
	}
	rows, err := r.pool.Query(ctx, `WITH matched_placements AS (
 SELECT * FROM data.v_ui_job_placements WHERE job_id=ANY($1::text[]) AND (event_id=ANY($2::text[]) OR (recovery_id<>'' AND recovery_id=ANY($2::text[])))
 ) SELECT DISTINCT p.event_id,p.job_id,p.generation,p.occurred_at,p.cluster,p.nodes,p.jobset_uid,COALESCE(p.recovery_id,'')
 FROM data.v_ui_job_placements p JOIN matched_placements c ON p.job_id=c.job_id AND p.generation IN (c.generation,c.generation-1)
 WHERE p.occurred_at<=c.occurred_at ORDER BY p.occurred_at DESC LIMIT 2001`, jobs, ids)
	if err != nil {
		return
	} // Migration may not be deployed; never invent a comparison.
	defer rows.Close()
	placements := []incidentPlacement{}
	for rows.Next() {
		var p incidentPlacement
		var nodes json.RawMessage
		if err = rows.Scan(&p.ID, &p.Job, &p.Generation, &p.Time, &p.Cluster, &nodes, &p.JobsetUID, &p.RecoveryID); err != nil {
			return
		}
		if json.Unmarshal(nodes, &p.Nodes) == nil {
			placements = append(placements, p)
		}
	}
	if rows.Err() != nil || len(placements) > 2000 {
		return
	}
	for i := range events {
		events[i].Placement = placementComparison(events[i], placements)
	}
}
