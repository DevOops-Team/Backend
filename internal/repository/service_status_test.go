package repository

import (
	"fmt"
	"testing"
	"time"
)

func serviceSnapshot(blocked bool, at time.Time) []byte {
	return []byte(fmt.Sprintf(`{"stateVersion":2,"observedAt":%q,"serviceInterruption":{"kind":"vpn","blocked":%t}}`, at.Format(time.RFC3339), blocked))
}

func TestServiceStatusAggregatesAllVPNIncidentsAndKeepsStaleOutagesBlocked(t *testing.T) {
	now := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name           string
		rows           [][]byte
		blocked, fresh bool
	}{
		{"no_known_outage", nil, false, true},
		{"resolved", [][]byte{serviceSnapshot(false, now)}, false, true},
		{"one_active_among_resolved", [][]byte{serviceSnapshot(false, now), serviceSnapshot(true, now)}, true, true},
		{"stale_active_never_clears", [][]byte{serviceSnapshot(true, now.Add(-5*time.Minute))}, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := aggregateServiceStatus(tc.rows, now)
			if err != nil || got.Blocked != tc.blocked || got.ProjectionFresh != tc.fresh {
				t.Fatalf("got %+v err=%v", got, err)
			}
		})
	}
	for _, raw := range [][]byte{[]byte(`{}`), []byte(`{"stateVersion":2,"observedAt":"invalid","serviceInterruption":{"kind":"vpn","blocked":false}}`), serviceSnapshot(false, now.Add(time.Minute))} {
		if _, err := aggregateServiceStatus([][]byte{raw}, now); err == nil {
			t.Fatalf("invalid snapshot accepted: %s", raw)
		}
	}
}
