package repository

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/DevOops-Team/Backend/internal/model"
)

type holdTestDB struct {
	item   map[string]types.AttributeValue
	get    *dynamodb.GetItemInput
	update *dynamodb.UpdateItemInput
}

func (db *holdTestDB) GetItem(_ context.Context, in *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	db.get = in
	return &dynamodb.GetItemOutput{Item: db.item}, nil
}

func (db *holdTestDB) UpdateItem(_ context.Context, in *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	db.update = in
	return &dynamodb.UpdateItemOutput{}, nil
}

func TestRequestHoldAfterRepair(t *testing.T) {
	ss := func(s string) types.AttributeValue { return &types.AttributeValueMemberS{Value: s} }
	db := &holdTestDB{item: map[string]types.AttributeValue{
		"event": &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
			"event_id": ss("original"), "job_id": ss("abc123"), "generation": holdNumber(2), "cluster": ss("eks-a"),
		}},
		"state": ss("HOLD"), "reason": ss("init failure is not transient; verify permissions and configuration before retry"),
		"hold_diagnostic": &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
			"stage": ss("RECEIVED"), "reason_code": ss("init_non_transient_failure"), "recorded_at": holdNumber(100),
		}},
	}}
	h := &Holds{db: db, table: "recovery"}
	in := model.HoldRequest{ID: "request-1", Action: model.HoldAfterRepair, Generation: 2, RecordedAt: 100, ReasonCode: "init_non_transient_failure", Note: "verified read"}
	result, err := h.Request(context.Background(), "original", "operator", in)
	if err != nil || result.State != "accepted" {
		t.Fatalf("Request = %+v, %v", result, err)
	}
	if !aws.ToBool(db.get.ConsistentRead) || stringOf(db.get.Key["pk"]) != "event#original" {
		t.Fatal("request must read the original recovery inbox item consistently")
	}
	if db.update.ExpressionAttributeNames["#request"] != "hold_recheck_request" ||
		aws.ToString(db.update.UpdateExpression) != "SET #request = :request, hold_poll_next_at = :zero" {
		t.Fatalf("unexpected update: %v", db.update)
	}
	req := holdMap(db.update.ExpressionAttributeValues[":request"])
	if stringOf(req["actor"]) != "operator" || stringOf(req["note"]) != "verified read" ||
		numberOf(req["generation"]) != 2 || numberOf(req["expires_at"])-numberOf(req["requested_at"]) != 900 {
		t.Fatalf("unexpected request record: %#v", req)
	}
	db.item["hold_recheck_request"] = &types.AttributeValueMemberM{Value: req}
	db.update = nil
	if _, err := h.Request(context.Background(), "original", "operator", in); err != nil || db.update != nil {
		t.Fatalf("same request should be returned without another write: %v", err)
	}
	in.ID = "request-2"
	if _, err := h.Request(context.Background(), "original", "operator", in); !errors.Is(err, ErrHoldChanged) {
		t.Fatalf("second unconsumed request should be rejected: %v", err)
	}
	db.item["hold_recheck_consumed"] = ss("request-1")
	in.RecordedAt = 99
	if _, err := h.Request(context.Background(), "original", "operator", in); !errors.Is(err, ErrHoldChanged) {
		t.Fatalf("stale HOLD version should be rejected: %v", err)
	}
}

func TestEvidenceRequestStatusSeparatesPublishingFromRecovery(t *testing.T) {
	now := time.Unix(100, 0)
	req := map[string]types.AttributeValue{
		"id":         &types.AttributeValueMemberS{Value: "request"},
		"expires_at": holdNumber(200),
	}
	for _, tc := range []struct {
		at        time.Time
		published int64
		want      string
	}{
		{now, 0, "accepted"}, {now, 90, "published"}, {time.Unix(201, 0), 90, "expired"},
	} {
		req["published_at"] = holdNumber(tc.published)
		if got := requestStatus(req, model.HoldPlacement, "", tc.at).State; got != tc.want {
			t.Errorf("request status = %q, want %q", got, tc.want)
		}
	}
	if holdAction("retry_limit_reached") != "" {
		t.Error("retry limit must never offer a recheck action")
	}
}

func TestEvidenceRequestReusesLifecycleEnvelope(t *testing.T) {
	s := model.HoldStatus{EventID: "original", JobID: "abc123", Cluster: "eks-b", Generation: 2, RecordedAt: 99}
	ss := func(s string) types.AttributeValue { return &types.AttributeValueMemberS{Value: s} }
	req := map[string]types.AttributeValue{"id": ss("request"), "action": ss(model.HoldInit), "pod_uid": ss("pod-uid"),
		"note": ss("operator-only"), "requested_at": holdNumber(100), "expires_at": holdNumber(1000)}
	first, err := evidenceRequestBody(s, req)
	if err != nil {
		t.Fatal(err)
	}
	var event envelope
	if err := json.Unmarshal(first, &event); err != nil {
		t.Fatal(err)
	}
	if event.EventID != "hold-recheck-original-request" || event.Type != "recovery.evidence_recheck_requested" ||
		event.Source != "backend" || event.Generation != 2 || event.Cluster != "eks-b" ||
		event.Payload["request_id"] != "request" || event.Payload["source_event_id"] != "original" ||
		event.Payload["pod_uid"] != "pod-uid" || event.Payload["note"] != nil {
		t.Fatalf("unexpected evidence request: %s", first)
	}
	second, err := evidenceRequestBody(s, req)
	if err != nil || string(second) != string(first) {
		t.Fatal("HTTP retries must reuse the same Kafka envelope")
	}
}

func TestHoldStatusDoesNotOfferActionFromOldDiagnostic(t *testing.T) {
	ss := func(s string) types.AttributeValue { return &types.AttributeValueMemberS{Value: s} }
	h := &Holds{}
	s := h.status(map[string]types.AttributeValue{
		"state": ss("HOLD"), "reason": ss("automatic recovery limit reached (3)"), "hold_reason_code": ss("retry_limit_reached"),
		"event": &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{"job_id": ss("abc"), "cluster": ss("eks-a"), "generation": holdNumber(2)}},
		"hold_diagnostic": &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
			"recorded_at": holdNumber(100), "reason_code": ss("config_mismatch"), "blocking_evidence": ss("old"),
		}},
	}, time.Unix(110, 0))
	if s.ReasonCode != "retry_limit_reached" || len(s.AvailableActions) != 0 || s.BlockingEvidence != "" {
		t.Fatalf("stale diagnostic used as current state: %+v", s)
	}
}

func TestStragglerCapacityRecheckUsesOriginalApprovalInbox(t *testing.T) {
	for _, code := range []string{"straggler_capacity_insufficient", "straggler_capacity_unknown"} {
		t.Run(code, func(t *testing.T) {
			ss := func(s string) types.AttributeValue { return &types.AttributeValueMemberS{Value: s} }
			db := &holdTestDB{item: map[string]types.AttributeValue{
				"event": &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
					"event_id": ss("original"), "job_id": ss("abc123"), "generation": holdNumber(2), "cluster": ss("eks-a"),
				}},
				"state": ss("HOLD"), "reason": ss(code), "hold_reason_code": ss(code),
				"hold_diagnostic": &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
					"stage": ss("RECEIVED"), "reason_code": ss(code), "recorded_at": holdNumber(100),
				}},
			}}
			h := &Holds{db: db, table: "recovery"}
			in := model.HoldRequest{ID: "operator-recheck", Action: model.HoldAfterRepair, Generation: 2, RecordedAt: 100, ReasonCode: code, Note: "capacity verified; same execution still slow"}
			result, err := h.Request(context.Background(), "original", "operator", in)
			if err != nil || result.State != "accepted" {
				t.Fatalf("recheck = %+v, %v", result, err)
			}
			if db.update.ExpressionAttributeNames["#request"] != "hold_recheck_request" ||
				aws.ToString(db.update.UpdateExpression) != "SET #request = :request, hold_poll_next_at = :zero" {
				t.Fatalf("must only persist an approval and wake HOLD polling: %+v", db.update)
			}
			req := holdMap(db.update.ExpressionAttributeValues[":request"])
			if stringOf(req["reason"]) != code || stringOf(req["actor"]) != "operator" || stringOf(req["note"]) != in.Note {
				t.Fatal("operator attestation must retain the original HOLD reason and execution")
			}
			db.item["hold_recheck_request"] = &types.AttributeValueMemberM{Value: req}
			db.update = nil
			if _, err := h.Request(context.Background(), "original", "operator", in); err != nil || db.update != nil {
				t.Fatalf("same request must not write again: %v", err)
			}
			in.ID = "another"
			if _, err := h.Request(context.Background(), "original", "operator", in); !errors.Is(err, ErrHoldChanged) {
				t.Fatalf("an unconsumed request must block duplicates: %v", err)
			}
			delete(db.item, "hold_recheck_request")
			for _, mutation := range []func(){
				func() { db.item["relocation_request"] = ss("already-started-rr") },
				func() { delete(db.item, "relocation_request"); db.item["relocation_cancelled"] = ss("cancelled") },
				func() { delete(db.item, "relocation_cancelled"); db.item["state"] = ss("RECOVERED") },
			} {
				mutation()
				if _, err := h.Request(context.Background(), "original", "operator", in); !errors.Is(err, ErrHoldChanged) {
					t.Fatalf("started, cancelled or completed recovery must reject rechecks: %v", err)
				}
			}
			db.item["state"] = ss("HOLD")
			in.Generation++
			if _, err := h.Request(context.Background(), "original", "operator", in); !errors.Is(err, ErrHoldChanged) {
				t.Fatalf("wrong generation must be rejected: %v", err)
			}
		})
	}
	if holdAction("straggler_migration_limit") != "" || holdAction("retry_limit_reached") != "" {
		t.Fatal("operator request must not expose automatic migration/retry limit overrides")
	}
}
