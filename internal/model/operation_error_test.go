package model

import (
	"encoding/json"
	"testing"
)

func TestHoldSnapshotPreservesOperationError(t *testing.T) {
	var status HoldStatus
	data := []byte(`{"sourceEventId":"event","operationError":{"schemaVersion":1,"recordedAt":100,"stage":"CLAIMED","stageLabel":"복구 권한 확보·재배치 요청 준비","exceptionType":"HTTPError","message":"API 접근 권한이 거부되었습니다.","httpStatus":403,"failureLocation":{"file":"executor.py","function":"submit","line":42}}}`)
	if err := json.Unmarshal(data, &status); err != nil {
		t.Fatal(err)
	}
	if status.OperationError == nil || status.OperationError.HTTPStatus != 403 || status.OperationError.FailureLocation.Function != "submit" {
		t.Fatalf("diagnostic lost: %+v", status)
	}
	output, err := json.Marshal(status)
	if err != nil {
		t.Fatal(err)
	}
	var again HoldStatus
	if err = json.Unmarshal(output, &again); err != nil || again.OperationError.Stage != "CLAIMED" {
		t.Fatal("response lost stage")
	}
}
