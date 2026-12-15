package repository

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/DevOops-Team/Backend/internal/model"
	"strconv"
	"strings"
	"time"
)

var ErrHoldChanged = errors.New("HOLD changed or action unavailable")
var ErrHoldProjectionUnavailable = errors.New("HOLD projection unavailable")

const recheckTTL = 15 * time.Minute
const holdProjectionMaxAge = 90 * time.Second

type holdProjection interface {
	ReadHold(context.Context, string) (model.HoldStatus, error)
	ReadHoldRequest(context.Context, string, string) (*model.HoldProjectionRequest, error)
}
type holdPublisher interface {
	publish(context.Context, string, string, []byte) error
	holdPublishingEnabled() bool
}

// Holds has no DynamoDB dependency. Only the recovery controller changes recovery state.
type Holds struct {
	projection holdProjection
	kafka      holdPublisher
	topic      string
	signingKey string
}

func NewHolds(projection holdProjection, kafka holdPublisher, topic, signingKey string) *Holds {
	return &Holds{projection: projection, kafka: kafka, topic: topic, signingKey: signingKey}
}
func (h *Holds) Get(ctx context.Context, id string) (model.HoldStatus, error) {
	s, err := h.projection.ReadHold(ctx, id)
	if err != nil {
		return s, err
	}
	if s.EventID != id {
		return s, ErrHoldProjectionUnavailable
	}
	if vpnHold(s) {
		// Data 023 intentionally excludes unknown actions from the request view.
		// VPN progress is already in the controller's authoritative state snapshot.
		s.LatestRequest = vpnRequestStatus(s.VPNRecheck, time.Now())
	} else {
		latest, err := h.projection.ReadHoldRequest(ctx, id, "")
		if err != nil {
			return s, err
		}
		if latest != nil && validHoldProjectionRequest(*latest) && latest.JobID == s.JobID && latest.Cluster == s.Cluster && latest.StateVersion == s.StateVersion && latest.RecordedAt == s.RecordedAt && latest.Generation == s.Generation && latest.ReasonCode == s.ReasonCode {
			copy := latest.Status
			if copy.State != "consumed" && copy.State != "completed" && copy.State != "rejected" && latest.ExpiresAt <= time.Now().Unix() {
				copy.State = "expired"
				copy.Outcome = "expired"
			}
			s.LatestRequest = &copy
		}
	}
	observed, err := time.Parse(time.RFC3339Nano, s.ObservedAt)
	age := time.Since(observed)
	s.ProjectionFresh = err == nil && age >= -30*time.Second && age <= holdProjectionMaxAge
	available := []string{}
	if s.ProjectionFresh && s.State == "HOLD" && s.StateVersion > 0 && s.RecordedAt > 0 && s.JobID != "" && s.Cluster != "" &&
		h.topic != "" && h.kafka != nil && h.kafka.holdPublishingEnabled() && len(h.signingKey) >= 32 {
		// The controller's snapshot and local supported actions must both permit the action.
		wanted := holdAction(s.ReasonCode)
		for _, action := range s.AvailableActions {
			if (action == wanted && action != "") || action == model.HoldFault || (action == model.HoldVPN && vpnHold(s) && (s.VPNRecheck == nil || !s.VPNRecheck.Pending)) {
				available = append(available, action)
				break
			}
		}
	}
	s.AvailableActions = available
	return s, nil
}
func holdAction(reason string) string {
	switch reason {
	case "old_placement_mismatch", "unclassified_job_failure":
		return model.HoldFault
	case "init_non_transient_failure", "config_mismatch", "registration_missing", "api_attempts_exhausted", "operation_error",
		"straggler_capacity_insufficient", "straggler_capacity_unknown", "stage_timeout", "original_jobset_missing":
		return model.HoldAfterRepair
	default:
		return model.HoldFault
	}
}
func (h *Holds) Request(ctx context.Context, id, actor string, in model.HoldRequest) (*model.HoldRequestStatus, error) {
	in.Note = strings.TrimSpace(in.Note)
	if actor == "" || in.StateVersion < 1 || ((in.Action == model.HoldAfterRepair || in.Action == model.HoldVPN) && in.Note == "") {
		return nil, ErrHoldChanged
	}
	if in.Action == model.HoldVPN {
		s, err := h.Get(ctx, id)
		if err != nil {
			return nil, err
		}
		// Return the existing read-only request; never publish another request for
		// a UUID already acknowledged by this source's controller snapshot.
		if latest := s.LatestRequest; latest != nil && latest.ID == in.ID {
			if s.Generation != in.Generation || s.RecordedAt != in.RecordedAt || s.ReasonCode != in.ReasonCode {
				return nil, ErrHoldChanged
			}
			return latest, nil
		}
		if !vpnHold(s) || !validHoldRequest(s, in) || (s.VPNRecheck != nil && s.VPNRecheck.Pending) {
			return nil, ErrHoldChanged
		}
		return h.publishRequest(ctx, s, actor, in)
	}
	old, err := h.projection.ReadHoldRequest(ctx, id, in.ID)
	if err != nil {
		return nil, err
	}
	if old != nil {
		if !validHoldProjectionRequest(*old) {
			return nil, ErrHoldProjectionUnavailable
		}
		if old.SourceEventID != id || old.Actor != actor || old.Generation != in.Generation || old.ReasonCode != in.ReasonCode ||
			old.RecordedAt != in.RecordedAt || old.StateVersion != in.StateVersion || old.Status.Action != in.Action || old.Note != in.Note {
			return nil, ErrHoldChanged
		}
		return &old.Status, nil
	}
	s, err := h.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if !validHoldRequest(s, in) {
		return nil, ErrHoldChanged
	}
	if latest := s.LatestRequest; latest != nil && (latest.State == "accepted" || latest.State == "published" || (latest.State == "completed" && !latest.Retryable)) {
		return nil, ErrHoldChanged
	}
	return h.publishRequest(ctx, s, actor, in)
}

func (h *Holds) publishRequest(ctx context.Context, s model.HoldStatus, actor string, in model.HoldRequest) (*model.HoldRequestStatus, error) {
	now := time.Now().UTC()
	body, err := holdRequestBody(s, actor, in, now, h.signingKey)
	if err != nil {
		return nil, err
	}
	if err := h.kafka.publish(ctx, h.topic, s.JobID, body); err != nil {
		return nil, fmt.Errorf("publish HOLD command: %w", err)
	}
	// This only acknowledges Kafka delivery; controller authorization and execution happen later.
	return &model.HoldRequestStatus{ID: in.ID, Action: in.Action, Handler: model.HoldHandler(in.Action), State: "published"}, nil
}
func validHoldRequest(s model.HoldStatus, in model.HoldRequest) bool {
	return s.State == "HOLD" && s.ProjectionFresh && s.StateVersion == in.StateVersion && s.Generation == in.Generation &&
		s.RecordedAt == in.RecordedAt && s.ReasonCode == in.ReasonCode && len(s.AvailableActions) == 1 && s.AvailableActions[0] == in.Action
}
func holdRequestBody(s model.HoldStatus, actor string, in model.HoldRequest, now time.Time, signingKey string) ([]byte, error) {
	event := envelope{EventID: "hold-recheck-" + s.EventID + "-" + in.ID, SchemaVersion: 1,
		Type: "recovery.evidence_recheck_requested", Source: "backend", OccurredAt: now.Format(time.RFC3339Nano),
		JobID: s.JobID, Generation: s.Generation, Cluster: s.Cluster, Payload: map[string]any{
			"request_id": in.ID, "source_event_id": s.EventID, "recovery_id": s.EventID, "action": in.Action,
			"state_version": in.StateVersion, "hold_recorded_at": in.RecordedAt, "reason_code": in.ReasonCode,
			"actor": actor, "note": in.Note, "requested_at": now.Unix(), "expires_at": now.Add(recheckTTL).Unix(),
		}}
	fields := []string{event.EventID, event.OccurredAt, s.EventID, in.ID, in.Action, s.JobID, strconv.Itoa(s.Generation), s.Cluster,
		strconv.FormatInt(in.StateVersion, 10), strconv.Itoa(in.RecordedAt), in.ReasonCode, actor, in.Note,
		strconv.FormatInt(now.Unix(), 10), strconv.FormatInt(now.Add(recheckTTL).Unix(), 10)}
	var canonical bytes.Buffer
	encoder := json.NewEncoder(&canonical)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(fields); err != nil {
		return nil, err
	}
	mac := hmac.New(sha256.New, []byte(signingKey))
	_, _ = mac.Write(bytes.TrimSuffix(canonical.Bytes(), []byte("\n")))
	event.Payload["signature"] = hex.EncodeToString(mac.Sum(nil))
	return json.Marshal(event)
}
