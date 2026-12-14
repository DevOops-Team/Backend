package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/DevOops-Team/Backend/internal/model"
)

type holdTestService struct {
	calls int
	actor string
	input model.HoldRequest
}

func (s *holdTestService) Get(_ context.Context, id string) (model.HoldStatus, error) {
	s.calls++
	return model.HoldStatus{EventID: id}, nil
}

func (s *holdTestService) Request(_ context.Context, _ string, actor string, in model.HoldRequest) (*model.HoldRequestStatus, error) {
	s.calls++
	s.actor = actor
	s.input = in
	return &model.HoldRequestStatus{ID: in.ID, Action: in.Action, State: "published"}, nil
}

func TestHoldRoutesRequireOperatorAndUseServerIdentity(t *testing.T) {
	const token = "test-operator-key-with-enough-bytes"
	const body = `{"stateVersion":1,"requestId":"0132e2d2-bb81-4222-8f8a-9a4060904c5d","action":"recheck_placement","generation":2,"reasonCode":"old_placement_pending","holdRecordedAt":100,"actor":"spoofed"}`
	s := &holdTestService{}
	r := NewRouterWithOperator(nil, "", HoldControl{Service: s, Actor: "operator", Token: token}, testOperator())
	for _, tc := range []struct {
		auth string
		want int
	}{{"", 401}, {"Bearer wrong", 401}, {"Bearer " + token, 202}} {
		req := httptest.NewRequest(http.MethodPost, "/api/admin/holds/original/requests", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", tc.auth)
		if tc.want == 202 {
			authorize(req)
		}
		req.Header.Set("X-Hold-Operator", "spoofed")
		out := httptest.NewRecorder()
		r.ServeHTTP(out, req)
		if out.Code != tc.want {
			t.Fatalf("status = %d, want %d: %s", out.Code, tc.want, out.Body.String())
		}
	}
	if s.calls != 1 || s.actor != "admin" || s.input.Action != model.HoldPlacement {
		t.Fatalf("unexpected service invocation: %+v", s)
	}
	if got := get(NewRouter(nil, ""), "/api/admin/holds/original").Code; got != http.StatusServiceUnavailable {
		t.Fatalf("disabled HOLD route = %d", got)
	}
}

func TestVPNRecheckUsesExistingAdminRouteAndSessionIdentity(t *testing.T) {
	s := &holdTestService{}
	r := NewRouterWithOperator(nil, "", HoldControl{Service: s, Actor: "operator", Token: "configured"}, testOperator())
	for _, note := range []string{"", "관리자 화면에서 VPN 현재 상태 재확인 요청"} {
		body := `{"stateVersion":1,"requestId":"0132e2d2-bb81-4222-8f8a-9a4060904c5d","action":"recheck_vpn","generation":1,"reasonCode":"collector_unhealthy","holdRecordedAt":100,"note":"` + note + `"}`
		req := httptest.NewRequest(http.MethodPost, "/api/admin/holds/original/requests", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		authorize(req)
		out := httptest.NewRecorder()
		r.ServeHTTP(out, req)
		want := 202
		if note == "" {
			want = 400
		}
		if out.Code != want {
			t.Fatal(out.Code, out.Body.String())
		}
	}
	if s.calls != 1 || s.actor != "admin" || s.input.Action != model.HoldVPN {
		t.Fatal(s)
	}
}

type diagnosticTestReader struct{ calls int }

func (d *diagnosticTestReader) Read(_ context.Context, s model.HoldStatus) model.RecoveryContext {
	d.calls++
	return model.RecoveryContext{CurrentOwnerStatus: "no_current_owner", RelatedStatus: "not_recorded", ObservedAt: "2026-12-14T00:00:00Z"}
}
func TestHoldDiagnosticsAreOperatorReadOnly(t *testing.T) {
	const token = "test-operator-key-with-enough-bytes"
	diagnostics := &diagnosticTestReader{}
	r := NewRouterWithOperator(nil, "", HoldControl{Service: &holdTestService{}, Actor: "operator", Token: token, Diagnostics: diagnostics}, testOperator())
	req := httptest.NewRequest(http.MethodGet, "/api/admin/holds/original", nil)
	denied := httptest.NewRecorder()
	r.ServeHTTP(denied, req)
	if denied.Code != 401 || diagnostics.calls != 0 {
		t.Fatalf("unauthorized diagnostics: %d / %d", denied.Code, diagnostics.calls)
	}
	req = httptest.NewRequest(http.MethodGet, "/api/admin/holds/original", nil)
	authorize(req)
	allowed := httptest.NewRecorder()
	r.ServeHTTP(allowed, req)
	if allowed.Code != 200 || diagnostics.calls != 1 || !strings.Contains(allowed.Body.String(), `"currentOwnerStatus":"no_current_owner"`) {
		t.Fatalf("diagnostics response: %d %s", allowed.Code, allowed.Body.String())
	}
	if allowed.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("diagnostic data must not be cached")
	}
}
