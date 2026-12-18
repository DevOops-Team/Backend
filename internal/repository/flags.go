package repository

import (
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
	unleash "github.com/Unleash/unleash-go-sdk/v5"
	"github.com/Unleash/unleash-go-sdk/v5/api"
	ucontext "github.com/Unleash/unleash-go-sdk/v5/context"
)

// CriteriaFlagPrefix selects the recovery-controller failure-judgment flags (ADR-55).
const CriteriaFlagPrefix = "recovery."

// Flags answers which criterion each recovery flag gives a job right now, with the same
// Unleash context the recovery controller sends (jobId · ffTest), so the job screen shows what a fault would use.
// Read-only: a Backend API token cannot change flags.
type Flags struct {
	client *unleash.Client
	ready  atomic.Bool
}

// NewFlags connects to Unleash (url ends with /api). Empty url or token = nil (no flags: everything baseline).
// It never blocks: until the first fetch succeeds Assign reports the flags as unavailable.
func NewFlags(url, token string) (*Flags, error) {
	if url == "" || token == "" {
		return nil, nil
	}
	client, err := unleash.NewClient(
		unleash.WithUrl(url),
		unleash.WithAppName("backend"),
		unleash.WithCustomHeaders(http.Header{"Authorization": {token}}),
		unleash.WithRefreshInterval(15*time.Second),
		unleash.WithDisableMetrics(true),
		unleash.WithStorage(&memoryStorage{}), // the root filesystem is read-only
	)
	if err != nil {
		return nil, err
	}
	f := &Flags{client: client}
	go func() {
		client.WaitForReady()
		f.ready.Store(true)
	}()
	return f, nil
}

// Assign returns the recovery flags (sorted by key) and the criterion each gives this job. ok is false while
// Unleash has not answered yet; the recovery controller then decides baseline too.
func (f *Flags) Assign(jobID, testName string) ([]model.CriterionAssignment, bool) {
	if f == nil || f.client == nil || !f.ready.Load() {
		return nil, false
	}
	ctx := ucontext.Context{Properties: map[string]string{"jobId": jobID, "ffTest": testName}}
	var out []model.CriterionAssignment
	for _, feature := range f.client.ListFeatures() {
		if !strings.HasPrefix(feature.Name, CriteriaFlagPrefix) {
			continue
		}
		v := f.client.GetVariant(feature.Name, unleash.WithVariantContext(ctx))
		out = append(out, model.CriterionAssignment{Key: feature.Name, Assigned: criterionOf(v)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, true
}

var criterionName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}$`)

// criterionOf reads a variant the way the recovery controller does (integrations/feature_flags.py): flag off or
// no strategy matched = baseline, a strategy without variants = candidate, otherwise the variant name.
func criterionOf(v *api.Variant) string {
	switch {
	case v == nil || !v.FeatureEnabled:
		return model.CriterionBaseline
	case !v.Enabled:
		return model.CriterionCandidate
	case criterionName.MatchString(v.Name):
		return v.Name
	}
	return model.CriterionBaseline
}

func (f *Flags) Close() {
	if f != nil && f.client != nil {
		_ = f.client.Close()
	}
}

// memoryStorage is unleash.DefaultStorage without the backup file.
type memoryStorage struct {
	mu   sync.RWMutex
	data map[string]interface{}
}

func (s *memoryStorage) Init(string, string) {
	s.mu.Lock()
	s.data = map[string]interface{}{}
	s.mu.Unlock()
}
func (s *memoryStorage) Reset(data map[string]interface{}, _ bool) error {
	s.mu.Lock()
	s.data = data
	s.mu.Unlock()
	return nil
}
func (s *memoryStorage) Load() error    { return nil }
func (s *memoryStorage) Persist() error { return nil }
func (s *memoryStorage) Get(key string) (interface{}, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	return v, ok
}
func (s *memoryStorage) List() []interface{} {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]interface{}, 0, len(s.data))
	for _, v := range s.data {
		out = append(out, v)
	}
	return out
}
