package operator

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

type signupStore struct {
	memoryStore
	calls    int
	username string
	password string
	err      error
}

func (s *signupStore) Register(_ context.Context, username, password string) error {
	s.calls++
	s.username, s.password = username, password
	return s.err
}

func registrationCall(store Store, origin, body string) *httptest.ResponseRecorder {
	a := Auth{Store: store, Origin: "https://devoops.site", Secure: true}
	r := gin.New()
	r.POST("/api/auth/register", a.Register)
	req := httptest.NewRequest(http.MethodPost, "/api/auth/register", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", origin)
	out := httptest.NewRecorder()
	r.ServeHTTP(out, req)
	return out
}

func TestRegistrationValidatesOriginAndInput(t *testing.T) {
	valid := `{"username":"learner","password":"eight123","password_confirmation":"eight123"}`
	for _, origin := range []string{"", "https://other.test"} {
		s := &signupStore{}
		if got := registrationCall(s, origin, valid); got.Code != 403 || s.calls != 0 {
			t.Fatal("origin accepted", got.Code, s.calls)
		}
	}
	for _, body := range []string{
		`{"username":"learner","password":"short","password_confirmation":"short"}`,
		`{"username":"learner","password":"eight123","password_confirmation":"different"}`,
		`{"username":"bad name","password":"eight123","password_confirmation":"eight123"}`,
		`{"username":"learner","password":"eight123","password_confirmation":"eight123","role":"operator"}`,
		`{"username":"learner","password":"eight123"}`,
		valid + "{}",
		strings.Repeat(" ", 2049) + valid,
	} {
		s := &signupStore{}
		got := registrationCall(s, "https://devoops.site", body)
		if got.Code != 400 || s.calls != 0 {
			t.Fatal("invalid input reached store", got.Code, s.calls, got.Body.String())
		}
	}
}

func TestRegistrationReturnsOnlyRegularIdentityAndErrors(t *testing.T) {
	body := `{"username":"learner","password":"eight123","password_confirmation":"eight123"}`
	s := &signupStore{}
	out := registrationCall(s, "https://devoops.site", body)
	var identity Identity
	if out.Code != 201 || json.Unmarshal(out.Body.Bytes(), &identity) != nil || identity != (Identity{Username: "learner", Role: "user"}) {
		t.Fatal(out.Code, out.Body.String())
	}
	if s.calls != 1 || s.username != "learner" || s.password != "eight123" || len(out.Result().Cookies()) != 0 ||
		strings.Contains(out.Body.String(), "eight123") || out.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("unsafe signup response", out.Body.String())
	}
	for _, tc := range []struct {
		err    error
		status int
	}{
		{ErrAccountExists, 409}, {ErrRegistrationInput, 400}, {errors.New("database unavailable"), 503},
	} {
		s = &signupStore{err: tc.err}
		if got := registrationCall(s, "https://devoops.site", body); got.Code != tc.status {
			t.Fatal(got.Code, got.Body.String())
		}
	}
	if got := registrationCall(nil, "https://devoops.site", body); got.Code != 503 {
		t.Fatal(got.Code)
	}
}

func TestRegistrationBoundsConcurrentHashing(t *testing.T) {
	registrationSlots <- struct{}{}
	registrationSlots <- struct{}{}
	defer func() { <-registrationSlots; <-registrationSlots }()
	s := &signupStore{}
	out := registrationCall(s, "https://devoops.site", `{"username":"learner","password":"eight123","password_confirmation":"eight123"}`)
	if out.Code != 429 || out.Header().Get("Retry-After") != "1" || s.calls != 0 {
		t.Fatal(out.Code, s.calls)
	}
}
