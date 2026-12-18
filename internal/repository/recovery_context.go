package repository

import (
	"context"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type recoveryDiagnosticDB interface {
	GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
}

// Read-only, bounded key lookups. No scans, writes, lock acquisition or recovery commands.
type RecoveryDiagnostics struct {
	db                          recoveryDiagnosticDB
	fencingTable, recoveryTable string
}

func NewRecoveryDiagnostics(db recoveryDiagnosticDB, fencingTable, recoveryTable string) *RecoveryDiagnostics {
	return &RecoveryDiagnostics{db, fencingTable, recoveryTable}
}
func (r *RecoveryDiagnostics) item(ctx context.Context, table, key, id string) (map[string]types.AttributeValue, string) {
	if r.db == nil || table == "" || id == "" {
		return nil, "unavailable"
	}
	out, err := r.db.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(table), Key: map[string]types.AttributeValue{key: &types.AttributeValueMemberS{Value: id}}, ConsistentRead: aws.Bool(true)})
	if err != nil || out == nil {
		return nil, "unavailable"
	}
	if len(out.Item) == 0 {
		return nil, "not_found"
	}
	return out.Item, "available"
}
func recoveryReference(item map[string]types.AttributeValue, id, job string) (*model.RecoveryReference, string) {
	ev, ok := item["event"].(*types.AttributeValueMemberM)
	if !ok || stringOf(ev.Value["job_id"]) != job || stringOf(ev.Value["event_id"]) != id {
		return nil, "identity_mismatch"
	}
	return &model.RecoveryReference{ID: id, JobID: job, SourceEventID: stringOf(ev.Value["event_id"]),
		SourceCategory: stringOf(ev.Value["category"]), Source: stringOf(ev.Value["source"]),
		State: stringOf(item["state"]), Stage: stringOf(item["stage"]), Reason: stringOf(item["reason"]),
		RelocationRequest: stringOf(item["relocation_request"]), SourceGeneration: numberOf(ev.Value["generation"]),
		Generation: numberOf(item["generation"]), Cluster: stringOf(ev.Value["cluster"])}, "available"
}
func (r *RecoveryDiagnostics) reference(ctx context.Context, id, job string) (*model.RecoveryReference, string) {
	item, status := r.item(ctx, r.recoveryTable, "pk", "event#"+id)
	if status != "available" {
		return nil, status
	}
	return recoveryReference(item, id, job)
}
func (r *RecoveryDiagnostics) Read(ctx context.Context, s model.HoldStatus) model.RecoveryContext {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	result := model.RecoveryContext{ObservedAt: time.Now().UTC().Format(time.RFC3339Nano), CurrentOwnerStatus: "unavailable", RelatedStatus: "not_recorded"}
	if s.JobID == "" || s.EventID == "" {
		return result
	}
	// The PostgreSQL projection retains the controller's explicit relatedEventId.
	result.RelatedRecoveryID = s.RelatedEventID
	if s.RelatedEventID != "" {
		result.LinkSource = "postgresql_projection"
	}
	// Recovery inbox can supply the explicit link for old HOLDs not resolved in the projection.
	selected, status := r.item(ctx, r.recoveryTable, "pk", "event#"+s.EventID)
	if status == "available" {
		ref, verified := recoveryReference(selected, s.EventID, s.JobID)
		if verified != "available" || (s.Generation > 0 && ref.SourceGeneration != s.Generation) {
			result.RelatedRecoveryID = ""
			result.LinkSource = ""
			result.RelatedStatus = "identity_mismatch"
		} else if id := stringOf(selected["related_event_id"]); id != "" {
			result.RelatedRecoveryID = id
			result.LinkSource = "dynamodb_recovery_record"
		}
	}
	if result.RelatedRecoveryID != "" {
		result.RelatedRecovery, result.RelatedStatus = r.reference(ctx, result.RelatedRecoveryID, s.JobID)
	}
	current, status := r.item(ctx, r.fencingTable, "job_id", s.JobID)
	result.CurrentOwnerStatus = status
	if status != "available" {
		return result
	}
	id := stringOf(current["recovery_id"])
	if id == "" {
		result.CurrentOwnerStatus = "no_current_owner"
		return result
	}
	result.CurrentOwnerID = id
	result.CurrentOwner, result.CurrentOwnerStatus = r.reference(ctx, id, s.JobID)
	if result.CurrentOwner != nil {
		result.CurrentOwner.Generation = numberOf(current["generation"])
		result.CurrentOwner.Stage = stringOf(current["recovery_phase"])
	}
	// Reject a torn observation when ownership changes during the lookup.
	again, check := r.item(ctx, r.fencingTable, "job_id", s.JobID)
	if check != "available" {
		result.CurrentOwner = nil
		result.CurrentOwnerID = ""
		result.CurrentOwnerStatus = "unavailable"
	} else if stringOf(again["recovery_id"]) != id || numberOf(again["generation"]) != numberOf(current["generation"]) || stringOf(again["recovery_phase"]) != stringOf(current["recovery_phase"]) {
		result.CurrentOwner = nil
		result.CurrentOwnerID = ""
		result.CurrentOwnerStatus = "changed"
	}
	result.ObservedAt = time.Now().UTC().Format(time.RFC3339Nano)
	return result
}

// LastRecoveryCriteria reads which failure-judgment criteria the job's current or last recovery froze (ADR-55):
// fencing job_id → recovery_id → recovery event#<id>.criteria (flag key → baseline · candidate).
// status: available · not_recorded (the recovery has no criteria: before ADR-55) · no_recovery · unavailable.
func (r *RecoveryDiagnostics) LastRecoveryCriteria(ctx context.Context, jobID string) (*model.CriteriaUse, string) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	fence, status := r.item(ctx, r.fencingTable, "job_id", jobID)
	if status == "not_found" {
		return nil, "no_recovery"
	}
	if status != "available" {
		return nil, status
	}
	id := stringOf(fence["recovery_id"])
	if id == "" {
		return nil, "no_recovery"
	}
	item, status := r.item(ctx, r.recoveryTable, "pk", "event#"+id)
	if status != "available" {
		return nil, status
	}
	if _, verified := recoveryReference(item, id, jobID); verified != "available" {
		return nil, verified
	}
	raw, ok := item["criteria"].(*types.AttributeValueMemberM)
	if !ok || len(raw.Value) == 0 {
		return nil, "not_recorded"
	}
	use := &model.CriteriaUse{RecoveryID: id, Criteria: map[string]string{}}
	for key, value := range raw.Value {
		if v := stringOf(value); v == model.CriterionBaseline || v == model.CriterionCandidate {
			use.Criteria[key] = v
		}
	}
	return use, "available"
}
