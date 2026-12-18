package repository

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
)

// UnleashAdmin changes the recovery controller's failure-judgment flags for the Admin page (ADR-55 · GPU-438).
// The token is the personal access token of the Unleash Editor user admin-page: it can change flags in the
// default project, not users or tokens. Unleash's event log records each change under that user.
type UnleashAdmin struct {
	base   string // http://unleash.platform.svc:4242 (no /api)
	token  string
	client *http.Client
}

const unleashProject = "default"
const unleashEnvironment = "production"

// NewUnleashAdmin returns nil when either value is empty (the Admin page shows "disabled").
func NewUnleashAdmin(base, token string) *UnleashAdmin {
	base = strings.TrimRight(strings.TrimSpace(base), "/")
	if base == "" || token == "" {
		return nil
	}
	return &UnleashAdmin{base: base, token: token, client: &http.Client{Timeout: 5 * time.Second}}
}

func (u *UnleashAdmin) do(ctx context.Context, method, path string, body any, out any) error {
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, u.base+path, reader)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", u.token)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := u.client.Do(req)
	if err != nil {
		return fmt.Errorf("unleash %s %s: %w", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return model.ErrNotFound
	}
	if resp.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("unleash %s %s: %d %s", method, path, resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(out)
}

func featurePath(key string) string {
	return "/api/admin/projects/" + unleashProject + "/features/" + url.PathEscape(key)
}

type unleashFeature struct {
	Name         string    `json:"name"`
	Description  string    `json:"description"`
	CreatedAt    time.Time `json:"createdAt"`
	Archived     bool      `json:"archived"`
	Environments []struct {
		Name       string                  `json:"name"`
		Enabled    bool                    `json:"enabled"`
		Strategies []model.UnleashStrategy `json:"strategies"`
	} `json:"environments"`
}

func (f unleashFeature) toModel() model.UnleashFlag {
	flag := model.UnleashFlag{Key: f.Name, Description: f.Description, CreatedAt: f.CreatedAt}
	for _, e := range f.Environments {
		if e.Name == unleashEnvironment {
			flag.Enabled, flag.Strategies = e.Enabled, e.Strategies
		}
	}
	return flag
}

// RecoveryFlags lists the non-archived recovery.* flags with their production state.
func (u *UnleashAdmin) RecoveryFlags(ctx context.Context) ([]model.UnleashFlag, error) {
	var list struct {
		Features []struct {
			Name string `json:"name"`
		} `json:"features"`
	}
	if err := u.do(ctx, http.MethodGet, "/api/admin/projects/"+unleashProject+"/features", nil, &list); err != nil {
		return nil, err
	}
	var out []model.UnleashFlag
	for _, f := range list.Features {
		if !strings.HasPrefix(f.Name, CriteriaFlagPrefix) {
			continue
		}
		flag, err := u.Flag(ctx, f.Name)
		if err != nil {
			return nil, err
		}
		out = append(out, flag)
	}
	return out, nil
}

// Flag reads one flag with its production strategies.
func (u *UnleashAdmin) Flag(ctx context.Context, key string) (model.UnleashFlag, error) {
	var f unleashFeature
	if err := u.do(ctx, http.MethodGet, featurePath(key), nil, &f); err != nil {
		return model.UnleashFlag{}, err
	}
	if f.Archived {
		return model.UnleashFlag{}, model.ErrNotFound
	}
	return f.toModel(), nil
}

// SetEnabled turns the production environment of the flag on or off.
func (u *UnleashAdmin) SetEnabled(ctx context.Context, key string, on bool) error {
	state := "off"
	if on {
		state = "on"
	}
	return u.do(ctx, http.MethodPost, featurePath(key)+"/environments/"+unleashEnvironment+"/"+state, nil, nil)
}

// UpdateStrategy replaces one production strategy (Unleash takes the whole strategy).
func (u *UnleashAdmin) UpdateStrategy(ctx context.Context, key string, s model.UnleashStrategy) error {
	if s.Segments == nil {
		s.Segments = []int{}
	}
	if s.Constraints == nil {
		s.Constraints = []model.UnleashConstraint{}
	}
	if s.Variants == nil {
		s.Variants = []model.UnleashVariant{}
	}
	return u.do(ctx, http.MethodPut, featurePath(key)+"/environments/"+unleashEnvironment+"/strategies/"+url.PathEscape(s.ID), s, nil)
}

// FlagEvents returns the latest changes of the flag (newest first), at most limit.
func (u *UnleashAdmin) FlagEvents(ctx context.Context, key string, limit int) ([]model.FlagEvent, error) {
	var out struct {
		Events []struct {
			Type        string    `json:"type"`
			CreatedBy   string    `json:"createdBy"`
			CreatedAt   time.Time `json:"createdAt"`
			Environment string    `json:"environment"`
		} `json:"events"`
	}
	if err := u.do(ctx, http.MethodGet, "/api/admin/events/"+url.PathEscape(key), nil, &out); err != nil {
		return nil, err
	}
	events := []model.FlagEvent{}
	for _, e := range out.Events {
		if e.Environment != "" && e.Environment != unleashEnvironment {
			continue
		}
		events = append(events, model.FlagEvent{Type: e.Type, By: e.CreatedBy, At: e.CreatedAt})
		if len(events) == limit {
			break
		}
	}
	return events, nil
}
