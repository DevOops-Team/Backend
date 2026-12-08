package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

var ErrInvalidEvidenceResult = errors.New("invalid HOLD evidence result")
var evidenceID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9:_.-]{0,191}$`)
var evidenceUUID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

type evidenceResult struct {
	EventID       string    `json:"event_id"`
	SchemaVersion int       `json:"schema_version"`
	Type          string    `json:"type"`
	Source        string    `json:"source"`
	JobID         string    `json:"job_id"`
	Generation    int       `json:"generation"`
	Cluster       string    `json:"cluster"`
	OccurredAt    time.Time `json:"occurred_at"`
	Payload       struct {
		RequestID     string `json:"request_id"`
		SourceEventID string `json:"source_event_id"`
		Action        string `json:"action"`
		Code          string `json:"result_code"`
		NewEventID    string `json:"new_event_id"`
	} `json:"payload"`
}

func validResultCode(code string) bool {
	return code == "published" || code == "no_evidence" || code == "lookup_failed" || code == "execution_inactive"
}

func parseEvidenceResult(key string, body []byte, now time.Time) (evidenceResult, error) {
	var result evidenceResult
	if len(body) > 64000 || json.Unmarshal(body, &result) != nil {
		return result, ErrInvalidEvidenceResult
	}
	p := result.Payload
	if result.SchemaVersion != 1 || result.Type != "recovery.evidence_recheck_result" ||
		result.Source != "classifier" || result.JobID == "" || key != result.JobID || result.Generation < 1 ||
		result.Cluster == "" || !evidenceID.MatchString(p.SourceEventID) || !evidenceUUID.MatchString(p.RequestID) ||
		p.Action != model.HoldFault || !validResultCode(p.Code) ||
		result.EventID != "hold-recheck-result/"+p.SourceEventID+"/"+p.RequestID ||
		result.OccurredAt.IsZero() || result.OccurredAt.After(now.Add(30*time.Second)) ||
		((p.Code == "published") != (p.NewEventID != "")) ||
		(p.NewEventID != "" && !evidenceID.MatchString(p.NewEventID)) {
		return result, ErrInvalidEvidenceResult
	}
	return result, nil
}

func evidenceCanRetry(req map[string]types.AttributeValue) bool {
	code := stringOf(holdMap(req["result"])["result_code"])
	return code == "lookup_failed" || code == "no_evidence"
}

// ApplyEvidenceResult updates request feedback only. Never grants recovery authority,
// changes HOLD/fencing, or treats publication as restored training.
func (h *Holds) ApplyEvidenceResult(ctx context.Context, key string, body []byte, now time.Time) error {
	result, err := parseEvidenceResult(key, body, now)
	if err != nil {
		return err
	}
	p := result.Payload
	item, err := h.read(ctx, p.SourceEventID)
	if errors.Is(err, model.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	req := holdMap(item["hold_evidence_request"])
	event := holdMap(item["event"])
	diagnostic := holdMap(item["hold_diagnostic"])
	if stringOf(req["id"]) != p.RequestID || stringOf(req["action"]) != p.Action ||
		numberOf(req["generation"]) != result.Generation || numberOf(event["generation"]) != result.Generation ||
		stringOf(event["job_id"]) != result.JobID || stringOf(event["cluster"]) != result.Cluster ||
		stringOf(item["state"]) != "HOLD" || !holdNotCancelled(item["relocation_cancelled"]) ||
		stringOf(item["reason"]) != stringOf(req["reason"]) ||
		numberOf(diagnostic["recorded_at"]) != numberOf(req["hold_recorded_at"]) ||
		numberOf(req["expires_at"]) <= int(now.Unix()) ||
		result.OccurredAt.Before(time.Unix(int64(numberOf(req["requested_at"])), 0).Add(-30*time.Second)) ||
		result.OccurredAt.After(time.Unix(int64(numberOf(req["expires_at"])), 0)) {
		return nil // Expired/replaced/mismatched request. Never update a newer HOLD.
	}
	if len(holdMap(req["result"])) > 0 {
		return nil
	} // First terminal result wins, including replay.
	feedback := map[string]types.AttributeValue{
		"event_id":    &types.AttributeValueMemberS{Value: result.EventID},
		"result_code": &types.AttributeValueMemberS{Value: p.Code},
		"result_at":   &types.AttributeValueMemberS{Value: result.OccurredAt.UTC().Format(time.RFC3339Nano)},
	}
	if p.NewEventID != "" {
		feedback["new_event_id"] = &types.AttributeValueMemberS{Value: p.NewEventID}
	}
	_, err = h.db.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(h.table), Key: holdKey(p.SourceEventID),
		UpdateExpression:         aws.String("SET #request.#result = :result"),
		ConditionExpression:      aws.String("#request = :previous AND #state = :hold AND #event = :event AND #reason = :reason AND hold_diagnostic = :diagnostic AND (attribute_not_exists(relocation_cancelled) OR attribute_type(relocation_cancelled, :nullType))"),
		ExpressionAttributeNames: map[string]string{"#request": "hold_evidence_request", "#result": "result", "#state": "state", "#event": "event", "#reason": "reason"},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":result": &types.AttributeValueMemberM{Value: feedback}, ":previous": item["hold_evidence_request"],
			":hold": &types.AttributeValueMemberS{Value: "HOLD"}, ":event": item["event"], ":reason": item["reason"],
			":diagnostic": item["hold_diagnostic"], ":nullType": &types.AttributeValueMemberS{Value: "NULL"},
		},
	})
	// A concurrent publish acknowledgement, replacement request or HOLD change is
	// reread on redelivery. Do not commit this offset before that retry.
	if err != nil {
		return fmt.Errorf("record HOLD evidence result: %w", err)
	}
	return nil
}
