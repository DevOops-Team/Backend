package operator

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

type accountTestStore struct {
	actor            Identity
	creates, updates int
	err              error
}

func (s *accountTestStore) Login(context.Context, string, string) (string, error) {
	return strings.Repeat("a", 64), nil
}
func (s *accountTestStore) Resolve(_ context.Context, token string) (Identity, error) {
	if token != strings.Repeat("a", 64) {
		return Identity{}, ErrCredentials
	}
	return s.actor, nil
}
func (s *accountTestStore) Revoke(context.Context, string) error { return nil }
func (s *accountTestStore) Accounts(context.Context, string) (AccountPage, error) {
	return AccountPage{Items: []Account{{Username: "learner", Role: "user", Permission: "read", Version: 1}}}, s.err
}
func (s *accountTestStore) CreateAccount(_ context.Context, actor Identity, input CreateAccount) (Account, error) {
	s.creates++
	if !actor.IsRoot {
		panic("untrusted manager call")
	}
	return Account{Username: input.Username, Role: input.Role, Permission: input.Permission, Version: 1}, s.err
}
func (s *accountTestStore) UpdateAccount(_ context.Context, actor Identity, name string, input UpdateAccount) (Account, error) {
	s.updates++
	return Account{Username: name, Role: input.Role, Permission: input.Permission, Disabled: *input.Disabled, Version: input.Version + 1}, s.err
}
func accountRouter(store *accountTestStore) *gin.Engine {
	a := Auth{Store: store, Origin: "https://devoops.site", Secure: true}
	r := gin.New()
	r.Use(a.Guard)
	r.GET("/api/admin/users", a.ListAccounts)
	r.POST("/api/admin/users", a.CreateManagedAccount)
	r.PATCH("/api/admin/users/:username", a.UpdateManagedAccount)
	r.GET("/api/admin/business", func(c *gin.Context) { c.Status(204) })
	r.POST("/api/admin/business", func(c *gin.Context) { c.Status(204) })
	r.DELETE("/api/admin/business", func(c *gin.Context) { c.Status(204) })
	return r
}
func accountCall(r *gin.Engine, method, path, body, origin string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Origin", origin)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Root", "true")
	req.AddCookie(&http.Cookie{Name: CookieName, Value: strings.Repeat("a", 64)})
	out := httptest.NewRecorder()
	r.ServeHTTP(out, req)
	return out
}
func TestOperatorPermissionMatrixAndRootIsolation(t *testing.T) {
	for _, permission := range []string{"read", "write", "all"} {
		s := &accountTestStore{actor: Identity{Username: "admin_songyi", Role: "operator", Permission: permission, Version: 1}}
		r := accountRouter(s)
		for _, method := range []string{"GET", "POST", "DELETE"} {
			want := 204
			if method == "POST" && permission == "read" || method == "DELETE" && permission != "all" {
				want = 403
			}
			if got := accountCall(r, method, "/api/admin/business", "", "https://devoops.site"); got.Code != want {
				t.Fatalf("%s %s: %d", permission, method, got.Code)
			}
		}
		got := accountCall(r, "POST", "/api/admin/users", `{"username":"forged","password":"test-password","role":"operator","permission":"all"}`, "https://devoops.site")
		if got.Code != 403 || s.creates != 0 {
			t.Fatalf("subordinate escalated: %s %d", permission, got.Code)
		}
	}
	for _, role := range []string{"user", "root", "unknown"} {
		s := &accountTestStore{actor: Identity{Username: "admin", Role: role, Permission: "all"}}
		if got := accountCall(accountRouter(s), "GET", "/api/admin/users", "", ""); got.Code == 200 {
			t.Fatal("name/role escalation", role)
		}
	}
}
func TestRootAccountCreationAndReadOnlyListing(t *testing.T) {
	s := &accountTestStore{actor: Identity{Username: "admin", Role: "operator", Permission: "all", IsRoot: true, Version: 2}}
	r := accountRouter(s)
	body := `{"username":"admin_songyi","password":"test-password","role":"operator","permission":"all"}`
	out := accountCall(r, "POST", "/api/admin/users", body, "https://devoops.site")
	if out.Code != 201 || s.creates != 1 || strings.Contains(out.Body.String(), "password") {
		t.Fatal(out.Code, out.Body.String())
	}
	s.actor = Identity{Username: "reader", Role: "operator", Permission: "read", Version: 1}
	out = accountCall(r, "GET", "/api/admin/users", "", "")
	if out.Code != 200 || !strings.Contains(out.Body.String(), `"canManage":false`) || !strings.Contains(out.Body.String(), "learner") {
		t.Fatal(out.Code, out.Body.String())
	}
}
func TestRootManagementRejectsForgeryCSRFAndProtectedRoot(t *testing.T) {
	s := &accountTestStore{actor: Identity{Username: "admin", Role: "operator", Permission: "all", IsRoot: true, Version: 1}}
	r := accountRouter(s)
	for _, body := range []string{
		`{"username":"other","password":"test-password","role":"operator","permission":"all","isRoot":true}`,
		`{"username":"admin","password":"test-password","role":"operator","permission":"all"}`,
		`{"username":"other","password":"test-password","role":"user","permission":"all"}`,
	} {
		if out := accountCall(r, "POST", "/api/admin/users", body, "https://devoops.site"); out.Code != 400 {
			t.Fatal(out.Code, out.Body.String())
		}
	}
	if out := accountCall(r, "POST", "/api/admin/users", `{}`, "https://evil.test"); out.Code != 403 {
		t.Fatal("CSRF", out.Code)
	}
	if out := accountCall(r, "PATCH", "/api/admin/users/admin", `{"role":"user","permission":"read","disabled":true,"version":1}`, "https://devoops.site"); out.Code != 400 {
		t.Fatal("root mutated", out.Code)
	}
	for _, body := range []string{`{"role":"operator","permission":"read","disabled":false}`, `{"role":"operator","permission":"read","version":1}`} {
		if out := accountCall(r, "PATCH", "/api/admin/users/other", body, "https://devoops.site"); out.Code != 400 {
			t.Fatal("incomplete update", out.Code)
		}
	}
	if s.creates != 0 || s.updates != 0 {
		t.Fatal("invalid mutation reached store")
	}
}
func TestPermissionChangeUsesVersionAndDoesNotLeakCredentials(t *testing.T) {
	s := &accountTestStore{actor: Identity{Username: "admin", Role: "operator", Permission: "all", IsRoot: true, Version: 1}}
	r := accountRouter(s)
	body := `{"role":"operator","permission":"read","disabled":false,"version":7}`
	out := accountCall(r, "PATCH", "/api/admin/users/other", body, "https://devoops.site")
	if out.Code != 200 || !strings.Contains(out.Body.String(), `"version":8`) {
		t.Fatal(out.Code, out.Body.String())
	}
	s.err = ErrAccountConflict
	if out = accountCall(r, "PATCH", "/api/admin/users/other", body, "https://devoops.site"); out.Code != 409 {
		t.Fatal(out.Code)
	}
	raw, _ := json.Marshal(s.actor)
	if strings.Contains(string(raw), "version") {
		t.Fatal("private session version exposed")
	}
}

func TestRootAllowsEveryOperationMethod(t *testing.T) {
	root := Identity{Username: "admin", Role: "operator", Permission: "all", IsRoot: true, Version: 1}
	for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		if !root.Allows(method) {
			t.Fatalf("root denied %s", method)
		}
	}
}
