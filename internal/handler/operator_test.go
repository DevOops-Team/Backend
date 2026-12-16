package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/DevOops-Team/Backend/internal/operator"
)

type operatorTestStore struct{}

func (operatorTestStore) Login(context.Context, string, string) (string, error) {
	return strings.Repeat("a", 64), nil
}
func (operatorTestStore) Resolve(_ context.Context, token string) (operator.Identity, error) {
	if token == strings.Repeat("a", 64) {
		return operator.Identity{Username: "admin", Role: "operator", Permission: "all"}, nil
	}
	return operator.Identity{}, operator.ErrCredentials
}
func (operatorTestStore) Revoke(context.Context, string) error { return nil }
func testOperator() operator.Auth {
	return operator.Auth{Store: operatorTestStore{}, Origin: "https://devoops.site", Secure: true}
}
func authorize(req *http.Request) {
	req.AddCookie(&http.Cookie{Name: operator.CookieName, Value: strings.Repeat("a", 64)})
	req.Header.Set("Origin", "https://devoops.site")
}

func TestAdminRoutesDenyMissingSessionAndSpoofedGatewayHeaders(t *testing.T) {
	r := NewRouterWithOperator(nil, "https://devoops.site", HoldControl{}, testOperator())
	for _, path := range []string{"/api/admin/gpus", "/api/admin/incidents", "/api/admin/recovery-jobs", "/api/admin/incidents/original/logs", "/api/admin/holds/original"} {
		req := httptest.NewRequest("GET", path, nil)
		req.Header.Set("Authorization", "Bearer trusted-looking-token")
		req.Header.Set("X-Hold-Operator", "admin")
		out := httptest.NewRecorder()
		r.ServeHTTP(out, req)
		if out.Code != 401 {
			t.Fatalf("%s: %d", path, out.Code)
		}
	}
}
