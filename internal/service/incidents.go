package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
)

const incidentPageSize = 100

type incidentCursor struct {
	Time time.Time `json:"at"`
	ID   string    `json:"id"`
}

func (s *JobService) TrainingIncidents(ctx context.Context, id, cursor string) (model.IncidentPage, error) {
	if !validJobID.MatchString(id) {
		return model.IncidentPage{}, invalid("invalid job id")
	}
	return s.incidentPage(ctx, model.IncidentQuery{JobID: id, Origin: "user", Cursor: cursor})
}
func (s *JobService) AdminIncidents(ctx context.Context, q model.IncidentQuery) (model.IncidentPage, error) {
	q.IncludeRaw = true
	if q.JobID != "" && !validJobID.MatchString(q.JobID) {
		return model.IncidentPage{}, invalid("invalid job id")
	}
	if len(q.RecoveryID) > 256 || strings.ContainsAny(q.RecoveryID, "\r\n") {
		return model.IncidentPage{}, invalid("invalid recovery id")
	}
	switch q.Origin {
	case "", "user", "platform", "injected", "unknown":
	default:
		return model.IncidentPage{}, invalid("invalid origin")
	}
	// Admin authentication/permissions are enforced by the router. The global
	// recovery workspace needs lifecycle records without a job/recovery filter.
	// Repository keyset pagination still bounds every page to 100 records.
	return s.incidentPage(ctx, q)
}
func (s *JobService) incidentPage(ctx context.Context, q model.IncidentQuery) (model.IncidentPage, error) {
	if q.Cursor != "" {
		if len(q.Cursor) > 1024 {
			return model.IncidentPage{}, invalid("invalid cursor")
		}
		raw, err := base64.RawURLEncoding.DecodeString(q.Cursor)
		var c incidentCursor
		if err != nil || json.Unmarshal(raw, &c) != nil || c.Time.IsZero() || c.ID == "" || len(c.ID) > 256 {
			return model.IncidentPage{}, invalid("invalid cursor")
		}
		q.Before, q.BeforeID = &c.Time, c.ID
	}
	q.Limit = incidentPageSize + 1
	if s.records == nil {
		return model.IncidentPage{}, upstream("incident data unavailable", fmt.Errorf("no data database"))
	}
	rows, err := s.records.Incidents(ctx, q)
	if err != nil {
		return model.IncidentPage{}, upstream("incident data unavailable", err)
	}
	if !q.IncludeRaw {
		for i := range rows {
			rows[i].Raw = nil
			rows[i].InitDetail = nil
			rows[i].InitReason = ""
			rows[i].Placement = nil
			rows[i].RawStatus = ""
			rows[i].RawSourceEventID = ""
		}
	}
	page := model.IncidentPage{Items: rows}
	if page.Items == nil {
		page.Items = []model.IncidentEvent{}
	}
	if len(rows) > incidentPageSize {
		page.Items = rows[:incidentPageSize]
		last := page.Items[len(page.Items)-1]
		raw, err := json.Marshal(incidentCursor{last.Time, last.ID})
		if err != nil {
			return model.IncidentPage{}, err
		}
		cursor := base64.RawURLEncoding.EncodeToString(raw)
		page.NextCursor = &cursor
	}
	return page, nil
}
