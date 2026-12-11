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

func TestIncidentLinksDoNotInventJobOrGeneration(t *testing.T) {
	value := IncidentEvent{SourceEventID: "fault-a", FaultEventID: "fault-a", DedupKey: "cluster/node/spot"}
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(encoded, &fields); err != nil {
		t.Fatal(err)
	}
	if fields["sourceEventId"] != "fault-a" || fields["faultEventId"] != "fault-a" || fields["dedupKey"] != "cluster/node/spot" {
		t.Fatal(string(encoded))
	}
	if _, ok := fields["jobId"]; ok {
		t.Fatal("invented job identity")
	}
	if fields["generation"] != nil {
		t.Fatal("invented generation")
	}
}

func TestInitFailureDisplayCodeIsPreserved(t *testing.T) {
	var status HoldStatus
	if err := json.Unmarshal([]byte(`{"initFailureCode":"init_s3_access_denied"}`), &status); err != nil {
		t.Fatal(err)
	}
	if status.InitFailureCode != "init_s3_access_denied" {
		t.Fatal(status)
	}
	encoded, err := json.Marshal(IncidentEvent{InitFailureCode: status.InitFailureCode})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), `"initFailureCode":"init_s3_access_denied"`) {
		t.Fatal(string(encoded))
	}
}
