package model

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestIncidentRecoveryDecisionFields(t *testing.T) {
	value := IncidentEvent{RecoveryAction: "RETRY_GROUP", RecoveryState: "RECOVERED"}
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), `"recoveryAction":"RETRY_GROUP"`) || !strings.Contains(string(encoded), `"recoveryState":"RECOVERED"`) {
		t.Fatal(string(encoded))
	}
	encoded, err = json.Marshal(IncidentEvent{})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "recoveryAction") || strings.Contains(string(encoded), "recoveryState") {
		t.Fatal("legacy event invented recovery facts")
	}
}
