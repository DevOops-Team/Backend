package operator

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

type memoryStore struct {
	token       string
	unavailable bool
	role        string
}

func (s *memoryStore) Login(_ context.Context, u, p string) (string, error) {
	if u != "admin" || p != "test-password" {
		return "", ErrCredentials
	}
	s.token = strings.Repeat("a", 64)
	return s.token, nil
}
func (s *memoryStore) Resolve(_ context.Context, token string) (Identity, error) {
	if s.unavailable {
		return Identity{}, errors.New("db down")
	}
	if token == s.token && s.token != "" {
		role := s.role
		if role == "" {
			role = "operator"
		}
		return Identity{Username: "admin", Role: role, Permission: "all"}, nil
	}
	return Identity{}, ErrCredentials
}
func (s *memoryStore) Revoke(_ context.Context, token string) error {
	if token == s.token {
		s.token = ""
	}
	return nil
}
func TestLoginCookieAuthorizationLogoutAndOrigin(t *testing.T) {
	store := &memoryStore{}
	a := Auth{Store: store, Origin: "https://devoops.site", Secure: true}
	r := gin.New()
	r.Use(a.Guard)
	r.POST("/api/auth/login", a.Login)
	r.GET("/api/auth/session", a.Session)
	r.POST("/api/auth/logout", a.Logout)
	r.POST("/api/admin/change", func(c *gin.Context) { c.Status(204) })
	call := func(method, path, body, origin string, cookie *http.Cookie) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Origin", origin)
		if cookie != nil {
			req.AddCookie(cookie)
		}
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		return rec
	}
	if got := call("POST", "/api/auth/login", `{"username":"admin","password":"test-password"}`, "https://evil.test", nil).Code; got != 403 {
		t.Fatal(got)
	}
	if got := call("POST", "/api/auth/login", `{"username":"admin","password":"bad"}`, a.Origin, nil).Code; got != 401 {
		t.Fatal(got)
	}
	login := call("POST", "/api/auth/login", `{"username":"admin","password":"test-password"}`, a.Origin, nil)
	if login.Code != 200 {
		t.Fatal(login.Body.String())
	}
	cookie := login.Result().Cookies()[0]
	if !cookie.Secure || !cookie.HttpOnly || cookie.SameSite != http.SameSiteStrictMode || cookie.Path != "/" {
		t.Fatalf("unsafe cookie: %+v", cookie)
	}
	if strings.Contains(login.Body.String(), cookie.Value) {
		t.Fatal("session token exposed in JSON")
	}
	if call("POST", "/api/admin/change", "", "", cookie).Code != 403 {
		t.Fatal("missing Origin allowed")
	}
	if call("POST", "/api/admin/change", "", a.Origin, cookie).Code != 204 {
		t.Fatal("session rejected")
	}
	store.unavailable = true
	if call("GET", "/api/auth/session", "", "", cookie).Code != 503 {
		t.Fatal("db failure allowed")
	}
	store.unavailable = false
	if call("POST", "/api/auth/logout", "", a.Origin, cookie).Code != 204 {
		t.Fatal("logout failed")
	}
	if call("GET", "/api/auth/session", "", "", cookie).Code != 401 {
		t.Fatal("revoked session accepted")
	}
}

func TestRegularUserSessionCannotEscalateToAdmin(t *testing.T) {
	store := &memoryStore{role: "user"}
	a := Auth{Store: store, Origin: "https://devoops.site", Secure: true}
	r := gin.New()
	r.Use(a.Guard)
	r.POST("/api/auth/login", a.Login)
	r.GET("/api/auth/session", a.Session)
	r.GET("/api/auth/operator-session", a.OperatorSession)
	r.GET("/api/admin/private", func(c *gin.Context) { c.Status(204) })
	r.POST("/api/admin/change", func(c *gin.Context) { c.Status(204) })
	req := httptest.NewRequest("POST", "/api/auth/login", strings.NewReader(`{"username":"admin","password":"test-password","role":"operator"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", a.Origin)
	login := httptest.NewRecorder()
	r.ServeHTTP(login, req)
	if login.Code != 200 || !strings.Contains(login.Body.String(), `"role":"user"`) {
		t.Fatal(login.Code, login.Body.String())
	}
	cookie := login.Result().Cookies()[0]
	for _, tc := range []struct {
		method, path string
		want         int
	}{{"GET", "/api/auth/session", 200}, {"GET", "/api/auth/operator-session", 403}, {"GET", "/api/admin/private", 403}, {"POST", "/api/admin/change", 403}} {
		req = httptest.NewRequest(tc.method, tc.path, nil)
		req.AddCookie(cookie)
		req.Header.Set("Origin", a.Origin)
		req.Header.Set("X-Hold-Operator", "admin")
		out := httptest.NewRecorder()
		r.ServeHTTP(out, req)
		if out.Code != tc.want {
			t.Fatalf("%s: %d %s", tc.path, out.Code, out.Body.String())
		}
	}
	store.role = "unknown"
	req = httptest.NewRequest("GET", "/api/auth/session", nil)
	req.AddCookie(cookie)
	out := httptest.NewRecorder()
	r.ServeHTTP(out, req)
	if out.Code != 503 {
		t.Fatal("unknown role accepted", out.Code)
	}
}
