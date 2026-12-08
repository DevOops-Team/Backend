package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/DevOops-Team/Backend/internal/model"
)

var ErrHoldChanged = errors.New("HOLD changed or action unavailable")

const recheckTTL = 15 * time.Minute

type holdDB interface {
	GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
	UpdateItem(context.Context, *dynamodb.UpdateItemInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
}

// Holds uses the recovery inbox. It only writes request metadata; the controller owns recovery state.
type holdPublisher interface {
	publish(context.Context, string, string, []byte) error
	holdPublishingEnabled() bool
}

type Holds struct {
	db    holdDB
	table string
	kafka holdPublisher
	topic string
}

func NewHolds(db *dynamodb.Client, table string, kafka *Lifecycle, topic string) *Holds {
	return &Holds{db: db, table: table, kafka: kafka, topic: topic}
}

func holdMap(v types.AttributeValue) map[string]types.AttributeValue {
	if m, ok := v.(*types.AttributeValueMemberM); ok {
		return m.Value
	}
	return nil
}

func holdKey(id string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"pk": &types.AttributeValueMemberS{Value: "event#" + id}}
}

func (h *Holds) read(ctx context.Context, id string) (map[string]types.AttributeValue, error) {
	out, err := h.db.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(h.table), Key: holdKey(id), ConsistentRead: aws.Bool(true)})
	if err != nil {
		return nil, fmt.Errorf("read recovery inbox: %w", err)
	}
	if stringOf(holdMap(out.Item["event"])["event_id"]) != id {
		return nil, model.ErrNotFound
	}
	return out.Item, nil
}

func (h *Holds) Get(ctx context.Context, id string) (model.HoldStatus, error) {
	item, err := h.read(ctx, id)
	if err != nil {
		return model.HoldStatus{}, err
	}
	return h.status(item, time.Now()), nil
}

func (h *Holds) status(item map[string]types.AttributeValue, now time.Time) model.HoldStatus {
	ev := holdMap(item["event"])
	d := holdMap(item["hold_diagnostic"])
	s := model.HoldStatus{
		EventID: stringOf(ev["event_id"]), JobID: stringOf(ev["job_id"]), Generation: numberOf(ev["generation"]),
		Cluster: stringOf(ev["cluster"]), State: stringOf(item["state"]), Stage: stringOf(item["stopped_stage"]),
		ReasonCode: stringOf(item["hold_reason_code"]), RelocationRequest: stringOf(item["relocation_request"]),
		RecordedAt: numberOf(d["recorded_at"]), AvailableActions: []string{},
	}
	if s.Stage == "" {
		s.Stage = stringOf(d["stage"])
	}
	if s.ReasonCode == "" {
		s.ReasonCode = stringOf(d["reason_code"])
	}
	// The diagnostic is captured on entry to HOLD; the current reason can change within it.
	if s.ReasonCode == stringOf(d["reason_code"]) && s.Stage == stringOf(d["stage"]) {
		s.BlockingEvidence = stringOf(d["blocking_evidence"])
		s.LastCheck = stringOf(d["last_check"])
	}
	if holdNotCancelled(item["relocation_cancelled"]) && s.State == "HOLD" && stringOf(item["reason"]) != "" &&
		s.Generation > 0 && s.RecordedAt > 0 && s.JobID != "" && s.Cluster != "" {
		action := holdAction(s.ReasonCode)
		// Capacity rechecks may only reopen the original, unsubmitted recovery.
		if stragglerCapacityHold(s.ReasonCode) && s.RelocationRequest != "" {
			action = ""
		}
		if action == model.HoldAfterRepair || (action != "" && h.topic != "" && h.kafka != nil && h.kafka.holdPublishingEnabled()) {
			s.AvailableActions = append(s.AvailableActions, action)
		}
	}
	approval := holdMap(item["hold_recheck_request"])
	evidence := holdMap(item["hold_evidence_request"])
	if numberOf(approval["requested_at"]) >= numberOf(evidence["requested_at"]) && stringOf(approval["id"]) != "" {
		s.LatestRequest = requestStatus(approval, model.HoldAfterRepair, stringOf(item["hold_recheck_consumed"]), now)
	} else if stringOf(evidence["id"]) != "" {
		s.LatestRequest = requestStatus(evidence, stringOf(evidence["action"]), "", now)
	}
	if s.LatestRequest != nil && s.LatestRequest.Retryable {
		s.LatestRequest.Retryable = s.State == "HOLD" && holdNotCancelled(item["relocation_cancelled"]) &&
			stringOf(evidence["reason"]) == stringOf(item["reason"]) &&
			numberOf(evidence["hold_recorded_at"]) == s.RecordedAt &&
			numberOf(evidence["generation"]) == s.Generation
	}
	return s
}

func holdNotCancelled(value types.AttributeValue) bool {
	_, null := value.(*types.AttributeValueMemberNULL)
	return value == nil || null
}

func holdAction(reason string) string {
	switch reason {
	case "old_placement_pending", "old_placement_incomplete":
		return model.HoldPlacement
	case "old_placement_mismatch", "unclassified_job_failure":
		return model.HoldFault
	case "init_identity_missing", "init_jobset_unverified":
		return model.HoldInit
	case "init_non_transient_failure", "config_mismatch", "registration_missing", "api_attempts_exhausted", "operation_error",
		"straggler_capacity_insufficient", "straggler_capacity_unknown":
		return model.HoldAfterRepair
	default:
		return ""
	}
}

func stragglerCapacityHold(reason string) bool {
	return reason == "straggler_capacity_insufficient" || reason == "straggler_capacity_unknown"
}

func requestStatus(req map[string]types.AttributeValue, action, consumed string, now time.Time) *model.HoldRequestStatus {
	id := stringOf(req["id"])
	status := "accepted"
	switch {
	case consumed != "" && id == consumed:
		status = "consumed"
	case validResultCode(stringOf(holdMap(req["result"])["result_code"])):
		status = "completed"
	case int64(numberOf(req["expires_at"])) <= now.Unix():
		status = "expired"
	case numberOf(req["published_at"]) > 0:
		status = "published"
	}
	feedback := holdMap(req["result"])
	return &model.HoldRequestStatus{ID: id, Action: action, State: status,
		ResultCode: stringOf(feedback["result_code"]), NewEventID: stringOf(feedback["new_event_id"]),
		ResultAt: stringOf(feedback["result_at"]), Retryable: status == "completed" && evidenceCanRetry(req)}
}

func (h *Holds) Request(ctx context.Context, id, actor string, in model.HoldRequest) (*model.HoldRequestStatus, error) {
	now := time.Now().UTC()
	item, err := h.read(ctx, id)
	if err != nil {
		return nil, err
	}
	s := h.status(item, now)
	approval := in.Action == model.HoldAfterRepair
	field := "hold_evidence_request"
	consumed := ""
	if approval {
		field = "hold_recheck_request"
		consumed = stringOf(item["hold_recheck_consumed"])
	}
	old := holdMap(item[field])
	if stringOf(old["id"]) == in.ID {
		if !approval && stringOf(old["action"]) != in.Action {
			return nil, ErrHoldChanged
		}
		status := requestStatus(old, in.Action, consumed, now)
		if approval || status.State != "accepted" {
			return status, nil
		}
		// Retry an unacknowledged publish only while it still targets the same HOLD.
		if !validHoldRequest(s, in) || numberOf(old["hold_recorded_at"]) != s.RecordedAt ||
			stringOf(old["reason"]) != stringOf(item["reason"]) {
			return nil, ErrHoldChanged
		}
		return h.publish(ctx, s, old, now)
	}
	retryAllowed := !approval && s.LatestRequest != nil && s.LatestRequest.ID == stringOf(old["id"]) && s.LatestRequest.Retryable
	terminalBlocked := !approval && validResultCode(stringOf(holdMap(old["result"])["result_code"])) && !evidenceCanRetry(old)
	if !validHoldRequest(s, in) || terminalBlocked || (stringOf(old["id"]) != consumed && int64(numberOf(old["expires_at"])) > now.Unix() && !retryAllowed) {
		return nil, ErrHoldChanged
	}
	req := map[string]types.AttributeValue{
		"id":           &types.AttributeValueMemberS{Value: in.ID},
		"actor":        &types.AttributeValueMemberS{Value: actor},
		"note":         &types.AttributeValueMemberS{Value: in.Note},
		"reason":       item["reason"],
		"generation":   holdMap(item["event"])["generation"],
		"requested_at": holdNumber(now.Unix()),
		"expires_at":   holdNumber(now.Add(recheckTTL).Unix()),
	}
	if !approval {
		req["action"] = &types.AttributeValueMemberS{Value: in.Action}
		req["hold_recorded_at"] = holdNumber(int64(s.RecordedAt))
		ev := holdMap(item["event"])
		for _, field := range []string{"node", "pod_uid", "pod_name", "jobset_uid"} {
			if stringOf(ev[field]) != "" {
				req[field] = ev[field]
			}
		}
	}
	if err := h.saveRequest(ctx, id, field, item, req, approval); err != nil {
		return nil, err
	}
	if approval {
		return requestStatus(req, in.Action, "", now), nil
	}
	return h.publish(ctx, s, req, now)
}

func validHoldRequest(s model.HoldStatus, in model.HoldRequest) bool {
	return s.Generation == in.Generation && s.RecordedAt == in.RecordedAt && s.ReasonCode == in.ReasonCode &&
		len(s.AvailableActions) == 1 && s.AvailableActions[0] == in.Action
}

func holdNumber(n int64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(n, 10)}
}

func (h *Holds) saveRequest(ctx context.Context, id, field string, item, req map[string]types.AttributeValue, approval bool) error {
	update := "SET #request = :request"
	condition := "#state = :hold AND #reason = :reason AND #event.#generation = :generation AND hold_diagnostic = :diagnostic AND (attribute_not_exists(relocation_cancelled) OR attribute_type(relocation_cancelled, :nullType))"
	names := map[string]string{"#request": field, "#state": "state", "#reason": "reason", "#event": "event", "#generation": "generation"}
	values := map[string]types.AttributeValue{
		":request":  &types.AttributeValueMemberM{Value: req},
		":nullType": &types.AttributeValueMemberS{Value: "NULL"},
		":hold":     &types.AttributeValueMemberS{Value: "HOLD"},
		":reason":   req["reason"], ":generation": req["generation"], ":diagnostic": item["hold_diagnostic"],
	}
	if item[field] == nil {
		condition += " AND attribute_not_exists(#request)"
	} else {
		condition += " AND #request = :previous"
		values[":previous"] = item[field]
	}
	if approval {
		update += ", hold_poll_next_at = :zero"
		values[":zero"] = holdNumber(0)
	}
	_, err := h.db.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(h.table), Key: holdKey(id), UpdateExpression: aws.String(update),
		ConditionExpression: aws.String(condition), ExpressionAttributeNames: names, ExpressionAttributeValues: values,
	})
	var conflict *types.ConditionalCheckFailedException
	if errors.As(err, &conflict) {
		return ErrHoldChanged
	}
	if err != nil {
		return fmt.Errorf("record HOLD request: %w", err)
	}
	return nil
}

func (h *Holds) publish(ctx context.Context, s model.HoldStatus, req map[string]types.AttributeValue, now time.Time) (*model.HoldRequestStatus, error) {
	id := stringOf(req["id"])
	action := stringOf(req["action"])
	body, err := evidenceRequestBody(s, req)
	if err != nil {
		return nil, err
	}
	if err := h.kafka.publish(ctx, h.topic, s.JobID, body); err != nil {
		return nil, fmt.Errorf("publish HOLD evidence request: %w", err)
	}
	_, err = h.db.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(h.table), Key: holdKey(s.EventID),
		UpdateExpression:         aws.String("SET hold_evidence_request.published_at = :at"),
		ConditionExpression:      aws.String("hold_evidence_request.#id = :id"),
		ExpressionAttributeNames: map[string]string{"#id": "id"},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":at": holdNumber(now.Unix()), ":id": &types.AttributeValueMemberS{Value: id},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("record published HOLD evidence request: %w", err)
	}
	return &model.HoldRequestStatus{ID: id, Action: action, State: "published"}, nil
}

func evidenceRequestBody(s model.HoldStatus, req map[string]types.AttributeValue) ([]byte, error) {
	id := stringOf(req["id"])
	action := stringOf(req["action"])
	payload := map[string]any{"request_id": id, "action": action, "source_event_id": s.EventID,
		"recovery_id": s.EventID, "hold_recorded_at": s.RecordedAt, "reason_code": s.ReasonCode, "expires_at": numberOf(req["expires_at"])}
	for _, field := range []string{"node", "pod_uid", "pod_name", "jobset_uid"} {
		if value := stringOf(req[field]); value != "" {
			payload[field] = value
		}
	}
	return json.Marshal(envelope{
		EventID:       "hold-recheck-" + s.EventID + "-" + id,
		SchemaVersion: 1, Type: "recovery.evidence_recheck_requested", Source: "backend",
		OccurredAt: time.Unix(int64(numberOf(req["requested_at"])), 0).UTC().Format("2006-01-02T15:04:05.000Z"),
		JobID:      s.JobID, Generation: s.Generation, Cluster: s.Cluster, Payload: payload,
	})
}
