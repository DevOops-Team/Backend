package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/jackc/pgx/v5"
)

// Read only Data-owned views. Missing schema is unavailable, never an empty authoritative status.
func (r *JobRecords) ReadHold(ctx context.Context, id string) (model.HoldStatus, error) {
	var s model.HoldStatus
	if r.pool == nil {
		return s, ErrHoldProjectionUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	var raw []byte
	err := r.pool.QueryRow(ctx, "SELECT snapshot FROM data.v_recovery_hold_state WHERE source_event_id=$1", id).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return s, model.ErrNotFound
	}
	if err != nil {
		return s, fmt.Errorf("%w: state view query", ErrHoldProjectionUnavailable)
	}
	if json.Unmarshal(raw, &s) != nil || s.EventID != id || s.StateVersion < 1 {
		return s, ErrHoldProjectionUnavailable
	}
	return s, nil
}
func (r *JobRecords) ReadHoldRequest(ctx context.Context, id, requestID string) (*model.HoldProjectionRequest, error) {
	if r.pool == nil {
		return nil, ErrHoldProjectionUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	var raw []byte
	err := r.pool.QueryRow(ctx, `SELECT request FROM data.v_recovery_hold_requests
  WHERE source_event_id=$1 AND ($2='' OR request_id=$2) ORDER BY requested_at DESC,request_id DESC LIMIT 1`, id, requestID).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("%w: request view query", ErrHoldProjectionUnavailable)
	}
	var result model.HoldProjectionRequest
	if json.Unmarshal(raw, &result) != nil || result.SourceEventID != id || result.Status.ID == "" || (requestID != "" && result.Status.ID != requestID) || !validHoldProjectionRequest(result) {
		return nil, ErrHoldProjectionUnavailable
	}
	return &result, nil
}

// 023 is required: do not guess handlers or turn an uncorrelated result into success.
func validHoldProjectionRequest(r model.HoldProjectionRequest) bool {
	handler := model.HoldHandler(r.Action)
	s := r.Status
	if handler == "" || r.Handler != handler || s.Action != r.Action || s.Handler != handler {
		return false
	}
	if s.State == "published" && s.Outcome == "" {
		return true
	}
	if handler == "controller" {
		switch s.State {
		case "accepted", "consumed", "rejected", "expired":
			return s.Outcome == s.State
		default:
			return false
		}
	}
	if s.State != "completed" {
		return false
	}
	switch s.ResultCode {
	case "published":
		return s.Outcome == "new_fault_event" && !s.Retryable
	case "no_evidence", "lookup_failed":
		return s.Outcome == s.ResultCode && s.Retryable
	case "execution_inactive":
		return s.Outcome == s.ResultCode && !s.Retryable
	default:
		return false
	}
}
