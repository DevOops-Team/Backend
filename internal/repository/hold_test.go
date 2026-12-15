package repository

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/DevOops-Team/Backend/internal/model"
	"strings"
	"testing"
	"time"
)

type holdTestProjection struct {
	state   model.HoldStatus
	request *model.HoldProjectionRequest
	err     error
}

func (p *holdTestProjection) ReadHold(context.Context, string) (model.HoldStatus, error) {
	return p.state, p.err
}
func (p *holdTestProjection) ReadHoldRequest(_ context.Context, _ string, id string) (*model.HoldProjectionRequest, error) {
	if p.request != nil && (id == "" || id == p.request.Status.ID) {
		return p.request, p.err
	}
	return nil, p.err
}

type holdTestPublisher struct {
	bodies [][]byte
	err    error
}

func (p *holdTestPublisher) holdPublishingEnabled() bool { return true }
func (p *holdTestPublisher) publish(_ context.Context, topic, key string, body []byte) error {
	if topic != "recovery.evidence.request" || key != "job" {
		return errors.New("wrong routing")
	}
	p.bodies = append(p.bodies, body)
	return p.err
}
func holdFixture() (*Holds, *holdTestProjection, *holdTestPublisher, model.HoldRequest) {
	p := &holdTestProjection{state: model.HoldStatus{EventID: "original", JobID: "job", Cluster: "eks-a", Generation: 2,
		State: "HOLD", Stage: "RECEIVED", StateVersion: 3, RecordedAt: 100, ReasonCode: "straggler_capacity_insufficient",
		ObservedAt: time.Now().UTC().Format(time.RFC3339Nano), AvailableActions: []string{model.HoldAfterRepair}}}
	producer := &holdTestPublisher{}
	in := model.HoldRequest{ID: "0132e2d2-bb81-4222-8f8a-9a4060904c5d", Action: model.HoldAfterRepair, StateVersion: 3, Generation: 2, RecordedAt: 100,
		ReasonCode: p.state.ReasonCode, Note: "GPU capacity and continuing slowdown verified"}
	return NewHolds(p, producer, "recovery.evidence.request", strings.Repeat("k", 32)), p, producer, in
}
func TestHoldRequestOnlyReadsSQLAndPublishesKafka(t *testing.T) {
	h, _, p, in := holdFixture()
	result, err := h.Request(context.Background(), "original", "web:operator", in)
	if err != nil || result.State != "published" || len(p.bodies) != 1 {
		t.Fatal(result, err)
	}
	var event envelope
	if err := json.Unmarshal(p.bodies[0], &event); err != nil {
		t.Fatal(err)
	}
	if event.JobID != "job" || event.Payload["action"] != model.HoldAfterRepair || event.Payload["state_version"] != float64(3) ||
		event.Payload["actor"] != "web:operator" || event.Payload["note"] != in.Note || len(event.Payload["signature"].(string)) != 64 {
		t.Fatal("missing signed scope")
	}
}
func TestHoldRequestRejectsStaleOrChangedProjection(t *testing.T) {
	for _, change := range []func(*holdTestProjection, *model.HoldRequest){
		func(p *holdTestProjection, _ *model.HoldRequest) {
			p.state.ObservedAt = time.Now().Add(-2 * time.Minute).Format(time.RFC3339Nano)
		},
		func(p *holdTestProjection, _ *model.HoldRequest) { p.state.State = "RECOVERED" },
		func(_ *holdTestProjection, in *model.HoldRequest) { in.StateVersion++ },
		func(_ *holdTestProjection, in *model.HoldRequest) { in.Generation++ },
		func(_ *holdTestProjection, in *model.HoldRequest) { in.Note = "" },
	} {
		h, p, k, in := holdFixture()
		change(p, &in)
		if _, err := h.Request(context.Background(), "original", "operator", in); !errors.Is(err, ErrHoldChanged) || len(k.bodies) != 0 {
			t.Fatal(err)
		}
	}
}
func TestHoldRetryUsesProjectedRequestAndKeepsKafkaFailureUnconfirmed(t *testing.T) {
	h, p, k, in := holdFixture()
	p.request = &model.HoldProjectionRequest{SourceEventID: "original", JobID: "job", Cluster: "eks-a", Action: model.HoldAfterRepair, Handler: "controller", Actor: "operator", Generation: 2, StateVersion: 3, RecordedAt: 100,
		ReasonCode: in.ReasonCode, Note: in.Note, Status: model.HoldRequestStatus{ID: in.ID, Action: in.Action, Handler: "controller", Outcome: "consumed", State: "consumed"}}
	result, err := h.Request(context.Background(), "original", "operator", in)
	if err != nil || result.State != "consumed" || len(k.bodies) != 0 {
		t.Fatal(result, err)
	}
	p.request = nil
	k.err = errors.New("broker unavailable")
	if _, err := h.Request(context.Background(), "original", "operator", in); err == nil {
		t.Fatal("Kafka failure acknowledged")
	}
}
func TestMissingProjectionFailsClosed(t *testing.T) {
	r := &JobRecords{}
	if _, err := r.ReadHold(context.Background(), "x"); !errors.Is(err, ErrHoldProjectionUnavailable) {
		t.Fatal(err)
	}
	h, p, k, in := holdFixture()
	p.err = ErrHoldProjectionUnavailable
	if _, err := h.Request(context.Background(), "original", "operator", in); !errors.Is(err, ErrHoldProjectionUnavailable) || len(k.bodies) != 0 {
		t.Fatal(err)
	}
}

func TestHoldSigningMatchesControllerVector(t *testing.T) {
	s := model.HoldStatus{EventID: "original", JobID: "job", Cluster: "eks-a", Generation: 2}
	in := model.HoldRequest{ID: "0132e2d2-bb81-4222-8f8a-9a4060904c5d", Action: model.HoldAfterRepair, StateVersion: 1, RecordedAt: 100,
		ReasonCode: "straggler_capacity_insufficient", Note: "capacity and slowdown verified <&>"}
	raw, err := holdRequestBody(s, "web:operator", in, time.Unix(1000, 0).UTC(), strings.Repeat("k", 32))
	if err != nil {
		t.Fatal(err)
	}
	var event envelope
	if err := json.Unmarshal(raw, &event); err != nil {
		t.Fatal(err)
	}
	if event.Payload["signature"] != "177c79560c755a4903d86d6178ca5c32eac270d55cdf6d390fb94ecdaa6780b0" {
		t.Fatal("Go/Python signing formats differ")
	}
}

func TestPriorHoldRequestDoesNotLockANewerHold(t *testing.T) {
	h, p, _, _ := holdFixture()
	p.request = &model.HoldProjectionRequest{SourceEventID: "original", Generation: 1, RecordedAt: 99, ReasonCode: "config_mismatch",
		Status: model.HoldRequestStatus{ID: "old-request", Action: model.HoldAfterRepair, State: "published"}, ExpiresAt: time.Now().Add(time.Minute).Unix()}
	result, err := h.Get(context.Background(), "original")
	if err != nil || result.LatestRequest != nil || len(result.AvailableActions) != 1 {
		t.Fatal(result, err)
	}
}

func TestData023ReceiptContractAndClassifierPublication(t *testing.T) {
	r := model.HoldProjectionRequest{Action: model.HoldFault, Handler: "classifier", Status: model.HoldRequestStatus{Action: model.HoldFault, Handler: "classifier", State: "completed", ResultCode: "published", Outcome: "new_fault_event"}}
	if !validHoldProjectionRequest(r) {
		t.Fatal("classifier publication without optional newEventId rejected")
	}
	for _, change := range []func(*model.HoldProjectionRequest){
		func(r *model.HoldProjectionRequest) { r.Handler = "controller" },
		func(r *model.HoldProjectionRequest) { r.Status.Handler = "controller" },
		func(r *model.HoldProjectionRequest) { r.Action = model.HoldInit },
		func(r *model.HoldProjectionRequest) { r.Status.Outcome = "COMPLETED" },
		func(r *model.HoldProjectionRequest) { r.Status.Action = model.HoldAfterRepair },
	} {
		bad := r
		change(&bad)
		if validHoldProjectionRequest(bad) {
			t.Fatal("mismatched receipt accepted", bad)
		}
	}
	r.Action = model.HoldAfterRepair
	r.Handler = "controller"
	r.Status = model.HoldRequestStatus{Action: r.Action, Handler: r.Handler, State: "consumed", Outcome: "consumed"}
	if !validHoldProjectionRequest(r) {
		t.Fatal("controller receipt rejected")
	}
	r.Status.State = "completed"
	if validHoldProjectionRequest(r) {
		t.Fatal("controller receipt called recovery complete")
	}
}
func TestUnsupportedHoldActionsAndChangedStateVersionCannotUnlock(t *testing.T) {
	h, p, k, in := holdFixture()
	for _, action := range []string{model.HoldPlacement, model.HoldInit, "unknown"} {
		in.Action = action
		if _, err := h.Request(context.Background(), "original", "operator", in); !errors.Is(err, ErrHoldChanged) || len(k.bodies) != 0 {
			t.Fatal(action, err)
		}
	}
	p.request = &model.HoldProjectionRequest{SourceEventID: "original", JobID: "job", Cluster: "eks-a", StateVersion: p.state.StateVersion - 1, Generation: p.state.Generation, RecordedAt: p.state.RecordedAt, ReasonCode: p.state.ReasonCode, Action: model.HoldAfterRepair, Handler: "controller", Status: model.HoldRequestStatus{ID: "old", Action: model.HoldAfterRepair, Handler: "controller", State: "published"}}
	result, err := h.Get(context.Background(), "original")
	if err != nil || result.LatestRequest != nil {
		t.Fatal("old state version attached", err)
	}
}

func TestAllScopedHoldsOfferOnlySnapshotAuthorizedRechecks(t *testing.T) {
	for _, reason := range []string{"ambiguous_job_failure", "classifier_hold", "site_heartbeat_alive", "future_hold_reason"} {
		t.Run(reason, func(t *testing.T) {
			h, p, k, in := holdFixture()
			p.state.ReasonCode = reason
			p.state.AvailableActions = []string{model.HoldFault}
			in.ReasonCode = reason
			in.Action = model.HoldFault
			in.Note = ""
			s, err := h.Get(context.Background(), "original")
			if err != nil || len(s.AvailableActions) != 1 || s.AvailableActions[0] != model.HoldFault {
				t.Fatal(s, err)
			}
			if _, err = h.Request(context.Background(), "original", "operator", in); err != nil || len(k.bodies) != 1 {
				t.Fatal(err)
			}
			p.state.AvailableActions = nil
			if _, err = h.Request(context.Background(), "original", "operator", in); !errors.Is(err, ErrHoldChanged) {
				t.Fatal("missing snapshot permission accepted", err)
			}
		})
	}
}
func TestReadOnlyRecheckCanBeOfferedDuringRepairBarrier(t *testing.T) {
	h, p, _, _ := holdFixture()
	p.state.ReasonCode = "init_non_transient_failure"
	p.state.AvailableActions = []string{model.HoldFault}
	s, err := h.Get(context.Background(), "original")
	if err != nil || len(s.AvailableActions) != 1 || s.AvailableActions[0] != model.HoldFault {
		t.Fatal(s, err)
	}
}

func TestOriginalTemplateRepairRequiresControllerSnapshotPermission(t *testing.T) {
	h, p, k, in := holdFixture()
	p.state.ReasonCode = "original_jobset_missing"
	in.ReasonCode = p.state.ReasonCode
	in.Note = "Original JobSet URI restored from the verified registration"
	s, err := h.Get(context.Background(), "original")
	if err != nil || len(s.AvailableActions) != 1 || s.AvailableActions[0] != model.HoldAfterRepair {
		t.Fatal(s, err)
	}
	if _, err = h.Request(context.Background(), "original", "operator", in); err != nil || len(k.bodies) != 1 {
		t.Fatal(err)
	}
	p.state.AvailableActions = []string{model.HoldFault}
	if _, err = h.Request(context.Background(), "original", "operator", in); !errors.Is(err, ErrHoldChanged) || len(k.bodies) != 1 {
		t.Fatal("repair bypassed controller barrier", err)
	}
}
