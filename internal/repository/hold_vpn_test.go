package repository

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
)

func vpnFixture() (*Holds, *holdTestProjection, *holdTestPublisher, model.HoldRequest) {
	h, p, k, in := holdFixture()
	p.state.ReasonCode = "collector_unhealthy"
	p.state.ServiceInterruption = &model.HoldInterruption{Kind: "vpn", Blocked: true}
	p.state.AvailableActions = []string{model.HoldVPN}
	in.Action = model.HoldVPN
	in.ReasonCode = p.state.ReasonCode
	in.Note = "관리자 화면에서 VPN 현재 상태 재확인 요청"
	return h, p, k, in
}

func TestVPNRequestUsesExistingSignedKafkaContract(t *testing.T) {
	h, p, k, in := vpnFixture()
	result, err := h.Request(context.Background(), "original", "web:operator", in)
	if err != nil || result.Handler != "controller" || result.State != "published" || len(k.bodies) != 1 {
		t.Fatal(result, err)
	}
	var event envelope
	if err := json.Unmarshal(k.bodies[0], &event); err != nil {
		t.Fatal(err)
	}
	q := event.Payload
	if event.Type != "recovery.evidence_recheck_requested" || event.Source != "backend" ||
		q["action"] != model.HoldVPN || event.Generation != p.state.Generation || q["note"] != in.Note ||
		q["source_event_id"] != "original" || q["request_id"] != in.ID ||
		q["expires_at"].(float64)-q["requested_at"].(float64) != 900 {
		t.Fatal(event)
	}
	// Same field order/canonicalization as K8s HoldControl.receive, including Korean note.
	fields := []string{event.EventID, event.OccurredAt, "original", in.ID, in.Action, "job", strconv.Itoa(in.Generation), "eks-a",
		strconv.FormatInt(in.StateVersion, 10), strconv.Itoa(in.RecordedAt), in.ReasonCode, "web:operator", in.Note,
		strconv.FormatInt(int64(q["requested_at"].(float64)), 10), strconv.FormatInt(int64(q["expires_at"].(float64)), 10)}
	raw, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	mac := hmac.New(sha256.New, []byte(strings.Repeat("k", 32)))
	if _, err := mac.Write(raw); err != nil {
		t.Fatal(err)
	}
	if q["signature"] != hex.EncodeToString(mac.Sum(nil)) {
		t.Fatal("signature differs from controller canonical input")
	}
	if p.state.State != "HOLD" {
		t.Fatal("read-only request changed recovery")
	}
}

func TestVPNRequestRequiresCurrentControllerAuthorization(t *testing.T) {
	for _, change := range []func(*Holds, *holdTestProjection, *model.HoldRequest){
		func(_ *Holds, p *holdTestProjection, _ *model.HoldRequest) { p.state.AvailableActions = nil },
		func(_ *Holds, p *holdTestProjection, _ *model.HoldRequest) { p.state.ServiceInterruption = nil },
		func(_ *Holds, p *holdTestProjection, _ *model.HoldRequest) { p.state.State = "IGNORED" },
		func(_ *Holds, p *holdTestProjection, _ *model.HoldRequest) {
			p.state.ObservedAt = time.Now().Add(-2 * time.Minute).Format(time.RFC3339)
		},
		func(_ *Holds, _ *holdTestProjection, in *model.HoldRequest) { in.Generation++ },
		func(_ *Holds, _ *holdTestProjection, in *model.HoldRequest) { in.StateVersion++ },
		func(_ *Holds, _ *holdTestProjection, in *model.HoldRequest) { in.Note = "" },
		func(h *Holds, _ *holdTestProjection, _ *model.HoldRequest) { h.signingKey = "" },
		func(_ *Holds, p *holdTestProjection, _ *model.HoldRequest) {
			p.state.VPNRecheck = &model.VPNRecheck{RequestID: "another", Pending: true, ExpiresAt: time.Now().Add(time.Minute).Unix()}
		},
	} {
		h, p, k, in := vpnFixture()
		change(h, p, &in)
		if _, err := h.Request(context.Background(), "original", "operator", in); !errors.Is(err, ErrHoldChanged) || len(k.bodies) != 0 {
			t.Fatal(err)
		}
	}
}

// Data 023 has no recheck_vpn rows. Only the existing state view is required.
type vpnStateOnly struct{ holdTestProjection }

func (p *vpnStateOnly) ReadHoldRequest(context.Context, string, string) (*model.HoldProjectionRequest, error) {
	return nil, errors.New("VPN must not depend on Data 023 request rows")
}
func TestVPNResultUsesControllerSnapshotAndCanRetryAfterFailure(t *testing.T) {
	_, fixture, k, in := vpnFixture()
	p := &vpnStateOnly{*fixture}
	h := NewHolds(p, k, "recovery.evidence.request", strings.Repeat("k", 32))
	for _, code := range []string{"published", "still_down", "lookup_failed", "execution_inactive"} {
		p.state.VPNRecheck = &model.VPNRecheck{RequestID: "previous", ExpiresAt: time.Now().Add(time.Minute).Unix(), ResultCode: code}
		status, err := h.Get(context.Background(), "original")
		if err != nil || status.LatestRequest == nil || status.LatestRequest.State != "consumed" || status.LatestRequest.ResultCode != code {
			t.Fatal(status, err)
		}
		if status.State != "HOLD" {
			t.Fatal("query result incorrectly completed recovery")
		}
	}
	p.state.VPNRecheck = &model.VPNRecheck{RequestID: "previous", ExpiresAt: time.Now().Add(time.Minute).Unix(), ResultCode: "lookup_failed"}
	if _, err := h.Request(context.Background(), "original", "operator", in); err != nil {
		t.Fatal(err)
	}
	if len(k.bodies) != 1 {
		t.Fatal("missing recheck")
	}
}

func TestVPNPendingSnapshotAndRepeatedUUIDNeverPublishAnotherRequest(t *testing.T) {
	h, p, k, in := vpnFixture()
	p.state.VPNRecheck = &model.VPNRecheck{RequestID: in.ID, Pending: true, ExpiresAt: time.Now().Add(time.Minute).Unix()}
	p.state.StateVersion++ // controller updated the pending latch after the original click
	status, err := h.Get(context.Background(), "original")
	if err != nil || len(status.AvailableActions) != 0 || status.LatestRequest.State != "accepted" {
		t.Fatal(status, err)
	}
	result, err := h.Request(context.Background(), "original", "operator", in)
	if err != nil || result.ID != in.ID || result.State != "accepted" || len(k.bodies) != 0 {
		t.Fatal(result, err)
	}
	p.state.VPNRecheck.ExpiresAt = time.Now().Add(-time.Minute).Unix()
	status, err = h.Get(context.Background(), "original")
	if err != nil || status.LatestRequest.State != "expired" || len(status.AvailableActions) != 0 {
		t.Fatal(status, err)
	}
}
