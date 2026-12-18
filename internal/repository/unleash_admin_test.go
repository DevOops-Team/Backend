package repository

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/DevOops-Team/Backend/internal/model"
)

const unleashFeatureJSON = `{"name":"recovery.straggler_policy","description":"d","createdAt":"2026-12-18T00:50:40Z","archived":false,
 "environments":[{"name":"development","enabled":true,"strategies":[]},
  {"name":"production","enabled":true,"strategies":[
   {"id":"s1","name":"flexibleRollout","title":"시험 라벨","disabled":false,"parameters":{"groupId":"g","rollout":"100","stickiness":"default"},
    "constraints":[{"contextName":"ffTest","operator":"IN","values":["straggler-v2"]}],"segments":[],"variants":[],"sortOrder":0},
   {"id":"s2","name":"flexibleRollout","title":"운영 비율","disabled":false,"parameters":{"groupId":"g","rollout":"10","stickiness":"jobId"},
    "constraints":[],"segments":[],"variants":[],"sortOrder":1}]}]}`

func TestUnleashAdmin(t *testing.T) {
	var calls []string
	var put map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "user:tok" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		calls = append(calls, r.Method+" "+r.URL.EscapedPath())
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/admin/projects/default/features":
			_, _ = io.WriteString(w, `{"version":1,"features":[{"name":"other.flag"},{"name":"recovery.straggler_policy"}]}`)
		case r.Method == http.MethodGet && r.URL.Path == "/api/admin/projects/default/features/recovery.straggler_policy":
			_, _ = io.WriteString(w, unleashFeatureJSON)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/admin/projects/default/features/"):
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodPut:
			_ = json.NewDecoder(r.Body).Decode(&put)
		case r.Method == http.MethodGet && r.URL.Path == "/api/admin/events/recovery.straggler_policy":
			_, _ = io.WriteString(w, `{"events":[{"type":"feature-environment-disabled","createdBy":"admin","createdAt":"2026-12-18T01:38:16Z","environment":"development"},
			 {"type":"feature-strategy-update","createdBy":"admin-page","createdAt":"2026-12-18T01:30:00Z","environment":"production"},
			 {"type":"feature-created","createdBy":"admin","createdAt":"2026-12-18T00:50:40Z"}]}`)
		}
	}))
	defer srv.Close()
	ctx := t.Context()
	if NewUnleashAdmin("", "t") != nil || NewUnleashAdmin(srv.URL, "") != nil {
		t.Fatal("empty URL or token must mean no admin client")
	}
	u := NewUnleashAdmin(srv.URL+"/", "user:tok")

	flags, err := u.RecoveryFlags(ctx)
	if err != nil || len(flags) != 1 {
		t.Fatalf("flags = %+v, %v; want only recovery.*", flags, err)
	}
	f := flags[0]
	if !f.Enabled || len(f.Strategies) != 2 || f.Strategies[0].Constraints[0].Values[0] != "straggler-v2" || f.Strategies[1].Parameters["rollout"] != "10" {
		t.Errorf("production flag = %+v", f)
	}
	if _, err := u.Flag(ctx, "recovery.gone"); err != model.ErrNotFound {
		t.Errorf("missing flag err = %v", err)
	}

	s := f.Strategies[1]
	s.Parameters["rollout"] = "30"
	if err := u.UpdateStrategy(ctx, f.Key, s); err != nil {
		t.Fatal(err)
	}
	if put["title"] != "운영 비율" || put["parameters"].(map[string]any)["rollout"] != "30" || put["segments"] == nil {
		t.Errorf("PUT body = %v; Unleash takes the whole strategy", put)
	}
	if err := u.SetEnabled(ctx, f.Key, false); err != nil {
		t.Fatal(err)
	}
	events, err := u.FlagEvents(ctx, f.Key, 5)
	if err != nil || len(events) != 2 || events[0].By != "admin-page" {
		t.Errorf("events = %+v, %v; want production and project-wide ones only", events, err)
	}
	want := []string{
		"PUT /api/admin/projects/default/features/recovery.straggler_policy/environments/production/strategies/s2",
		"POST /api/admin/projects/default/features/recovery.straggler_policy/environments/production/off",
	}
	for _, w := range want {
		found := false
		for _, c := range calls {
			found = found || c == w
		}
		if !found {
			t.Errorf("missing call %s in %v", w, calls)
		}
	}
}
