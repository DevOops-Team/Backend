package repository

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/twmb/franz-go/pkg/kgo"
	"strings"
	"testing"
	"time"
)

const resultRequestID = "11111111-1111-4111-8111-111111111111"

func resultFixture() (*Holds, *holdTestDB, time.Time) {
	ss := func(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} }
	req := map[string]types.AttributeValue{"id": ss(resultRequestID), "action": ss(model.HoldFault), "generation": holdNumber(2),
		"reason": ss("unclassified_job_failure"), "hold_recorded_at": holdNumber(700), "requested_at": holdNumber(900), "expires_at": holdNumber(1800), "published_at": holdNumber(901)}
	db := &holdTestDB{item: map[string]types.AttributeValue{
		"event": &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{"event_id": ss("source"), "job_id": ss("abc123"), "cluster": ss("eks-a"), "generation": holdNumber(2)}},
		"state": ss("HOLD"), "reason": ss("unclassified_job_failure"),
		"hold_diagnostic":       &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{"recorded_at": holdNumber(700), "reason_code": ss("unclassified_job_failure")}},
		"hold_evidence_request": &types.AttributeValueMemberM{Value: req},
	}}
	return &Holds{db: db, table: "inbox"}, db, time.Unix(1000, 0)
}
func resultBody(code string) []byte {
	env := map[string]any{"event_id": "hold-recheck-result/source/" + resultRequestID, "schema_version": 1,
		"type": "recovery.evidence_recheck_result", "source": "classifier", "job_id": "abc123", "generation": 2, "cluster": "eks-a",
		"occurred_at": time.Unix(1000, 0).UTC().Format(time.RFC3339),
		"payload":     map[string]any{"request_id": resultRequestID, "source_event_id": "source", "action": model.HoldFault, "result_code": code}}
	if code == "published" {
		env["payload"].(map[string]any)["new_event_id"] = "new-fault"
	}
	b, _ := json.Marshal(env)
	return b
}
func TestEvidenceResultCodesAreFeedbackOnlyAndReplayDoesNotWrite(t *testing.T) {
	for _, code := range []string{"published", "no_evidence", "lookup_failed", "execution_inactive"} {
		t.Run(code, func(t *testing.T) {
			h, db, now := resultFixture()
			if err := h.ApplyEvidenceResult(t.Context(), "abc123", resultBody(code), now); err != nil {
				t.Fatal(err)
			}
			if db.update == nil || aws.ToString(db.update.UpdateExpression) != "SET #request.#result = :result" {
				t.Fatal("result must only update request feedback")
			}
			condition := aws.ToString(db.update.ConditionExpression)
			for _, part := range []string{"#request = :previous", "#state = :hold", "#event = :event", "hold_diagnostic = :diagnostic", "relocation_cancelled"} {
				if !strings.Contains(condition, part) {
					t.Fatal(condition)
				}
			}
			feedback := db.update.ExpressionAttributeValues[":result"]
			req := holdMap(db.item["hold_evidence_request"])
			req["result"] = feedback
			status := h.status(db.item, now).LatestRequest
			if status.State != "completed" || status.ResultCode != code || status.Retryable != (code == "lookup_failed" || code == "no_evidence") {
				t.Fatalf("%+v", status)
			}
			if (status.NewEventID != "") != (code == "published") {
				t.Fatal(status)
			}
			db.update = nil
			if err := h.ApplyEvidenceResult(t.Context(), "abc123", resultBody(code), now); err != nil || db.update != nil {
				t.Fatalf("duplicate wrote: %v", err)
			}
			if stringOf(db.item["state"]) != "HOLD" {
				t.Fatal("feedback changed recovery authority")
			}
			same, err := h.Request(t.Context(), "source", "operator", model.HoldRequest{ID: resultRequestID, Action: model.HoldFault})
			if err != nil || same.State != "completed" || db.update != nil {
				t.Fatalf("same request reissued: %+v %v", same, err)
			}
		})
	}
}
func TestEvidenceResultRejectsWrongExpiredAndChangedRequests(t *testing.T) {
	cases := map[string]func(map[string]types.AttributeValue){
		"request": func(i map[string]types.AttributeValue) {
			holdMap(i["hold_evidence_request"])["id"] = &types.AttributeValueMemberS{Value: "other"}
		},
		"action": func(i map[string]types.AttributeValue) {
			holdMap(i["hold_evidence_request"])["action"] = &types.AttributeValueMemberS{Value: model.HoldInit}
		},
		"generation": func(i map[string]types.AttributeValue) { holdMap(i["event"])["generation"] = holdNumber(3) },
		"job": func(i map[string]types.AttributeValue) {
			holdMap(i["event"])["job_id"] = &types.AttributeValueMemberS{Value: "other"}
		},
		"cluster": func(i map[string]types.AttributeValue) {
			holdMap(i["event"])["cluster"] = &types.AttributeValueMemberS{Value: "eks-b"}
		},
		"expired": func(i map[string]types.AttributeValue) {
			holdMap(i["hold_evidence_request"])["expires_at"] = holdNumber(999)
		},
		"state":  func(i map[string]types.AttributeValue) { i["state"] = &types.AttributeValueMemberS{Value: "RECOVERED"} },
		"reason": func(i map[string]types.AttributeValue) { i["reason"] = &types.AttributeValueMemberS{Value: "changed"} },
		"diagnostic": func(i map[string]types.AttributeValue) {
			holdMap(i["hold_diagnostic"])["recorded_at"] = holdNumber(701)
		},
		"cancel": func(i map[string]types.AttributeValue) {
			i["relocation_cancelled"] = &types.AttributeValueMemberBOOL{Value: false}
		},
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			h, db, now := resultFixture()
			change(db.item)
			if err := h.ApplyEvidenceResult(t.Context(), "abc123", resultBody("published"), now); err != nil || db.update != nil {
				t.Fatalf("mismatch wrote: %v", err)
			}
		})
	}
}
func TestMalformedEvidenceResultDoesNotReadOrWrite(t *testing.T) {
	for _, field := range []string{"event_id", "source", "job_id", "generation", "schema_version", "result_code", "request_id", "action", "new_event_id"} {
		t.Run(field, func(t *testing.T) {
			h, db, now := resultFixture()
			var body map[string]any
			_ = json.Unmarshal(resultBody("published"), &body)
			if field == "result_code" || field == "request_id" || field == "action" {
				body["payload"].(map[string]any)[field] = "bad"
			} else if field == "new_event_id" {
				delete(body["payload"].(map[string]any), field)
			} else {
				body[field] = "bad"
			}
			encoded, _ := json.Marshal(body)
			if err := h.ApplyEvidenceResult(t.Context(), "abc123", encoded, now); !errors.Is(err, ErrInvalidEvidenceResult) || db.get != nil || db.update != nil {
				t.Fatalf("invalid accepted: %v", err)
			}
		})
	}
	h, _, now := resultFixture()
	if err := h.ApplyEvidenceResult(t.Context(), "wrong-key", resultBody("published"), now); !errors.Is(err, ErrInvalidEvidenceResult) {
		t.Fatal(err)
	}
}

type resultFailDB struct {
	*holdTestDB
	err error
}

func (db resultFailDB) UpdateItem(context.Context, *dynamodb.UpdateItemInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	return nil, db.err
}
func TestResultDBFailureIsRetryableAndCommitFollowsStorage(t *testing.T) {
	h, db, now := resultFixture()
	h.db = resultFailDB{db, errors.New("storage down")}
	if err := h.ApplyEvidenceResult(t.Context(), "abc123", resultBody("published"), now); err == nil {
		t.Fatal("lost storage error")
	}
	calls := 0
	record := &kgo.Record{Key: []byte("abc123"), Value: resultBody("published")}
	commit := func(context.Context, ...*kgo.Record) error { calls++; return nil }
	apply := func(ctx context.Context, key string, body []byte) error {
		return h.ApplyEvidenceResult(ctx, key, body, now)
	}
	if err := processEvidenceRecord(t.Context(), record, apply, commit); err == nil || calls != 0 {
		t.Fatal("committed failed storage")
	}
	h.db = db
	if err := processEvidenceRecord(t.Context(), record, apply, commit); err != nil || calls != 1 {
		t.Fatal("did not commit persisted feedback", err)
	}
	if err := processEvidenceRecord(t.Context(), record, func(context.Context, string, []byte) error { return ErrInvalidEvidenceResult }, commit); err != nil || calls != 2 {
		t.Fatal("poison message blocked following results")
	}
}
func TestCompletedResultDoesNotMakeOldHoldRetryable(t *testing.T) {
	h, db, now := resultFixture()
	holdMap(db.item["hold_evidence_request"])["result"] = &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{"result_code": &types.AttributeValueMemberS{Value: "lookup_failed"}}}
	db.item["state"] = &types.AttributeValueMemberS{Value: "RECOVERED"}
	if h.status(db.item, now).LatestRequest.Retryable {
		t.Fatal("offered retry after recovery")
	}
}

type resultPublisher struct{ calls int }

func (p *resultPublisher) holdPublishingEnabled() bool { return true }
func (p *resultPublisher) publish(context.Context, string, string, []byte) error {
	p.calls++
	return nil
}

type resultMemoryDB struct{ *holdTestDB }

func (db resultMemoryDB) UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	db.update = in
	if request, ok := in.ExpressionAttributeValues[":request"]; ok {
		db.item["hold_evidence_request"] = request
	}
	if result, ok := in.ExpressionAttributeValues[":result"]; ok {
		holdMap(db.item["hold_evidence_request"])["result"] = result
	}
	if at, ok := in.ExpressionAttributeValues[":at"]; ok {
		holdMap(db.item["hold_evidence_request"])["published_at"] = at
	}
	return &dynamodb.UpdateItemOutput{}, nil
}
func TestLookupFailurePermitsOneNewRequestBeforeExpiry(t *testing.T) {
	h, db, _ := resultFixture()
	h.db = resultMemoryDB{db}
	publisher := &resultPublisher{}
	h.kafka = publisher
	h.topic = "recovery.evidence.request"
	now := time.Now().UTC()
	req := holdMap(db.item["hold_evidence_request"])
	req["requested_at"] = holdNumber(now.Add(-10 * time.Second).Unix())
	req["expires_at"] = holdNumber(now.Add(890 * time.Second).Unix())
	var env map[string]any
	_ = json.Unmarshal(resultBody("lookup_failed"), &env)
	env["occurred_at"] = now.Format(time.RFC3339Nano)
	body, _ := json.Marshal(env)
	if err := h.ApplyEvidenceResult(t.Context(), "abc123", body, now); err != nil {
		t.Fatal(err)
	}
	if !h.status(db.item, now).LatestRequest.Retryable {
		t.Fatal("lookup failure did not unlock current HOLD")
	}
	in := model.HoldRequest{ID: "22222222-2222-4222-8222-222222222222", Action: model.HoldFault, Generation: 2, RecordedAt: 700, ReasonCode: "unclassified_job_failure"}
	status, err := h.Request(t.Context(), "source", "operator", in)
	if err != nil || status.State != "published" || publisher.calls != 1 {
		t.Fatalf("%+v %v calls=%d", status, err, publisher.calls)
	}
	if _, err := h.Request(t.Context(), "source", "operator", in); err != nil || publisher.calls != 1 {
		t.Fatal("same request re-published", err)
	}
	in.ID = "33333333-3333-4333-8333-333333333333"
	if _, err := h.Request(t.Context(), "source", "operator", in); !errors.Is(err, ErrHoldChanged) {
		t.Fatal("parallel retry accepted", err)
	}
}
