package repository

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/DevOops-Team/Backend/internal/model"
)

// RequestStop scopes an accepted stop to the current fencing generation. It
// also accepts the observed predecessor of an active recovery of that run.
func (f *Fencing) RequestStop(ctx context.Context, jobID string, generation int, at time.Time) (int, error) {
	n := func(value int) types.AttributeValue { return &types.AttributeValueMemberN{Value: strconv.Itoa(value)} }
	result, err := f.db.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:           aws.String(f.table),
		Key:                 map[string]types.AttributeValue{"job_id": &types.AttributeValueMemberS{Value: jobID}},
		UpdateExpression:    aws.String("SET user_stop_requested_generation = generation, user_stop_requested_at = :at"),
		ConditionExpression: aws.String("(generation = :gen OR (generation = :next AND recovery_from_gen = :gen AND recovery_to_gen = :next AND attribute_exists(recovery_id))) AND (attribute_not_exists(user_stop_requested_generation) OR user_stop_requested_generation <> generation)"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":gen": n(generation), ":next": n(generation + 1),
			":at": &types.AttributeValueMemberN{Value: strconv.FormatInt(at.Unix(), 10)},
		},
		ReturnValues:                        types.ReturnValueUpdatedNew,
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
	})
	var conflict *types.ConditionalCheckFailedException
	if err == nil {
		return numberOf(result.Attributes["user_stop_requested_generation"]), nil
	}
	if !errors.As(err, &conflict) {
		return 0, err
	}
	current := numberOf(conflict.Item["generation"])
	requested := numberOf(conflict.Item["user_stop_requested_generation"])
	activeSuccessor := current == generation+1 && numberOf(conflict.Item["recovery_from_gen"]) == generation &&
		numberOf(conflict.Item["recovery_to_gen"]) == current && stringOf(conflict.Item["recovery_id"]) != ""
	if requested == current && (current == generation || activeSuccessor) {
		return current, nil // A retry keeps the first accepted timestamp.
	}
	return 0, model.ErrGenerationMoved
}

// Stopping uses only the fields needed to protect the status projection.
func (f *Fencing) Stopping(ctx context.Context, jobIDs []string) (map[string]int, error) {
	keys := make([]map[string]types.AttributeValue, 0, len(jobIDs))
	seen := make(map[string]bool, len(jobIDs))
	for _, id := range jobIDs {
		if !seen[id] {
			keys = append(keys, map[string]types.AttributeValue{"job_id": &types.AttributeValueMemberS{Value: id}})
			seen[id] = true
		}
	}
	stops := make(map[string]int)
	for len(keys) != 0 {
		n := min(100, len(keys))
		pending := map[string]types.KeysAndAttributes{f.table: {
			Keys: keys[:n], ConsistentRead: aws.Bool(true),
			ProjectionExpression: aws.String("job_id, generation, user_stop_requested_generation"),
		}}
		keys = keys[n:]
		for attempts := 0; len(pending) != 0; attempts++ {
			if attempts == 3 {
				return nil, fmt.Errorf("fencing batch read left unprocessed jobs")
			}
			result, err := f.db.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: pending})
			if err != nil {
				return nil, err
			}
			for _, item := range result.Responses[f.table] {
				generation := numberOf(item["generation"])
				if generation > 0 && generation == numberOf(item["user_stop_requested_generation"]) {
					stops[stringOf(item["job_id"])] = generation
				}
			}
			pending = result.UnprocessedKeys
		}
	}
	return stops, nil
}
