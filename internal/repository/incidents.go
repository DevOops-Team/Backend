package repository

import (
	"context"
	"fmt"

	"github.com/DevOops-Team/Backend/internal/model"
)

// Incidents reads the restricted Data view; a missing DB/migration is an error, never a fake empty result.
func (r *JobRecords) Incidents(ctx context.Context, q model.IncidentQuery) ([]model.IncidentEvent, error) {
	if r.pool == nil {
		return nil, fmt.Errorf("incident database is not configured")
	}
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	rows, err := r.pool.Query(ctx, `SELECT event_id,event_type,occurred_at,COALESCE(job_id,''),generation,
 COALESCE(cluster,''),COALESCE(node,''),COALESCE(source,''),event_class,origin,category,topic,suggested_action,recovery_id,phase,reason,message,
 COALESCE(to_jsonb(v)->>'recovery_action',''),COALESCE(to_jsonb(v)->>'recovery_state',''),
 COALESCE(to_jsonb(v)->>'source_event_id',''),COALESCE(to_jsonb(v)->>'fault_event_id',''),COALESCE(to_jsonb(v)->>'dedup_key',''),
 COALESCE(h.snapshot->>'state',''),COALESCE(h.snapshot->>'reasonCode',''),COALESCE(h.snapshot->>'relatedEventId',''),
 COALESCE(vpn.snapshot->'serviceInterruption'->>'kind','')='vpn', COALESCE(vpn.snapshot->>'initFailureCode',''),COALESCE(vpn.snapshot->>'initFailureSourceEventId','')
 FROM data.v_ui_incident_events v
 LEFT JOIN data.v_recovery_hold_state h ON v.event_type='recovery.held'
 AND h.source_event_id=COALESCE(NULLIF(to_jsonb(v)->>'source_event_id',''),NULLIF(v.recovery_id,''))
 AND h.snapshot->>'jobId'=v.job_id
 AND ((h.snapshot->>'state'='STALE' AND h.snapshot->>'reasonCode'='execution_generation_superseded')
   OR (h.snapshot->>'state'='IGNORED' AND h.snapshot->>'reasonCode'='existing_recovery_linked'))
 LEFT JOIN data.v_recovery_hold_state vpn ON v.event_type IN ('recovery.held','recovery.decided','recovery.completed','job.init_failed')
 AND vpn.source_event_id=CASE WHEN v.event_type='job.init_failed' THEN v.event_id ELSE COALESCE(NULLIF(to_jsonb(v)->>'source_event_id',''),NULLIF(v.recovery_id,'')) END
 AND vpn.snapshot->>'jobId'=v.job_id AND vpn.snapshot->>'cluster'=v.cluster
 WHERE event_type<>'recovery.state' AND ($1='' OR job_id=$1) AND ($2='' OR origin=$2) AND ($3='' OR recovery_id=$3)
 AND ($4 OR event_class<>'lifecycle') AND ($5::timestamptz IS NULL OR (occurred_at,event_id)<($5,$6))
 AND ($8='' OR v.event_id=$8)
 AND ($7::bigint<>0 OR (event_type NOT LIKE 'checkpoint.%' AND event_type <> 'job.progress'))
 ORDER BY occurred_at DESC,event_id DESC LIMIT NULLIF($7::bigint,0)`, q.JobID, q.Origin, q.RecoveryID, q.IncludeLifecycle, q.Before, q.BeforeID, q.Limit, q.EventID)
	if err != nil {
		return nil, fmt.Errorf("query incident events: %w", err)
	}
	defer rows.Close()
	out := []model.IncidentEvent{}
	for rows.Next() {
		var e model.IncidentEvent
		if err := rows.Scan(&e.ID, &e.Type, &e.Time, &e.JobID, &e.Generation, &e.Cluster, &e.Node, &e.Source, &e.Class, &e.Origin, &e.Category, &e.Topic, &e.SuggestedAction, &e.RecoveryID, &e.Phase, &e.Reason, &e.Message, &e.RecoveryAction, &e.RecoveryState, &e.SourceEventID, &e.FaultEventID, &e.DedupKey, &e.CurrentRecoveryState, &e.CurrentRecoveryReason, &e.RelatedRecoveryID, &e.VPNIncident, &e.InitFailureCode, &e.InitFailureSourceEventID); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	if q.IncludeRaw {
		r.attachIncidentRaw(ctx, out)
		r.attachIncidentPlacements(ctx, out)
	}
	return out, nil
}
