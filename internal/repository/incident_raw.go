package repository

import (
	"context"
	"encoding/json"
	"github.com/DevOops-Team/Backend/internal/model"
	"strings"
)

type incidentRaw struct {
	id, job, cluster, reason string
	raw, detail              json.RawMessage
}

func (r *JobRecords) attachIncidentRaw(ctx context.Context, events []model.IncidentEvent) {
	if len(events) == 0 {
		return
	}
	for i := range events {
		if controllerDiagnosticOnly(events[i].Reason) {
			applyIncidentRaw(&events[i], nil)
		}
	}
	ids := []string{}
	for _, e := range events {
		if controllerDiagnosticOnly(e.Reason) {
			continue
		}
		for _, id := range []string{e.InitFailureSourceEventID, e.ID, e.SourceEventID, e.RecoveryID} {
			if id != "" {
				ids = append(ids, id)
			}
		}
	}
	if len(ids) == 0 {
		return
	}
	rows, err := r.pool.Query(ctx, `SELECT event_id,COALESCE(job_id,''),COALESCE(cluster,''),raw,init_detail,init_reason FROM data.v_ui_incident_raw WHERE event_id=ANY($1::text[])`, ids)
	if err != nil {
		for i := range events {
			if !controllerDiagnosticOnly(events[i].Reason) {
				events[i].RawStatus = "unavailable"
			}
		}
		return
	}
	defer rows.Close()
	found := map[string]incidentRaw{}
	for rows.Next() {
		var d incidentRaw
		if err = rows.Scan(&d.id, &d.job, &d.cluster, &d.raw, &d.detail, &d.reason); err != nil {
			break
		}
		found[d.id] = d
	}
	if err != nil || rows.Err() != nil {
		for i := range events {
			if !controllerDiagnosticOnly(events[i].Reason) {
				events[i].RawStatus = "unavailable"
			}
		}
		return
	}
	for i := range events {
		applyIncidentRaw(&events[i], found)
	}
}
func applyIncidentRaw(e *model.IncidentEvent, found map[string]incidentRaw) {
	e.Raw = nil
	e.InitDetail = nil
	e.InitReason = ""
	e.RawSourceEventID = ""
	e.RawStatus = "not_recorded"
	if controllerDiagnosticOnly(e.Reason) {
		e.RawStatus = "not_applicable"
		return
	}
	for _, id := range []string{e.InitFailureSourceEventID, e.ID, e.SourceEventID, e.RecoveryID} {
		d, ok := found[id]
		if !ok {
			continue
		}
		if id != e.ID && (e.JobID == "" || e.Cluster == "" || d.job != e.JobID || d.cluster != e.Cluster) {
			continue
		}
		if len(d.raw) == 0 && len(d.detail) == 0 && d.reason == "" {
			continue
		}
		e.Raw, e.InitDetail, e.InitReason, e.RawSourceEventID = d.raw, d.detail, d.reason, d.id
		e.RawStatus = "available"
		return
	}
}

func controllerDiagnosticOnly(reason string) bool {
	reason = strings.ToLower(reason)
	return reason == "operation_error" || reason == "api_attempts_exhausted" || strings.HasPrefix(reason, "operation error:") || strings.HasPrefix(reason, "api attempt budget exhausted:")
}
