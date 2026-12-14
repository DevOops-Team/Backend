package model

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestRecoveryContextJSONPreservesDistinctOwnershipAndLink(t *testing.T) {
	in := RecoveryContext{ObservedAt: "2026-12-14T00:00:00Z", CurrentOwnerID: "current", CurrentOwnerStatus: "available", CurrentOwner: &RecoveryReference{ID: "current", JobID: "job", SourceEventID: "fault", Stage: "RESUMING", Generation: 3}, RelatedRecoveryID: "past", RelatedStatus: "not_found"}
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var out RecoveryContext
	if err = json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	if out.CurrentOwner.ID == out.RelatedRecoveryID || out.CurrentOwner.Generation != 3 || out.RelatedRecovery != nil {
		t.Fatalf("%s", b)
	}
	if !strings.Contains(string(b), `"currentOwnerId":"current"`) {
		t.Fatalf("%s", b)
	}
}
