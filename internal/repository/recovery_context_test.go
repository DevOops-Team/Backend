package repository

import (
	"context"
	"errors"
	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"testing"
)

type diagnosticDB struct {
	values     map[string]map[string]types.AttributeValue
	fail       bool
	fenceReads int
	moved      bool
	calls      int
}

func sv(s string) types.AttributeValue { return &types.AttributeValueMemberS{Value: s} }
func nv(s string) types.AttributeValue { return &types.AttributeValueMemberN{Value: s} }
func (d *diagnosticDB) GetItem(_ context.Context, in *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	d.calls++
	if in.ConsistentRead == nil || !*in.ConsistentRead {
		panic("diagnostic reads must be consistent")
	}
	if d.fail {
		return nil, errors.New("access denied")
	}
	key := ""
	for k, v := range in.Key {
		key = stringOf(v)
		if k == "job_id" {
			d.fenceReads++
			if d.moved && d.fenceReads > 1 {
				return &dynamodb.GetItemOutput{Item: map[string]types.AttributeValue{"recovery_id": sv("later"), "generation": nv("3")}}, nil
			}
		}
	}
	return &dynamodb.GetItemOutput{Item: d.values[key]}, nil
}
func inbox(id, job string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"event": &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{"event_id": sv(id), "job_id": sv(job), "generation": nv("1"), "category": sv("infra")}}, "generation": nv("2"), "state": sv("RESUMING"), "relocation_request": sv("rr-" + id)}
}
func setupDiagnostics() (*RecoveryDiagnostics, *diagnosticDB, model.HoldStatus) {
	db := &diagnosticDB{values: map[string]map[string]types.AttributeValue{"event#selected": inbox("selected", "job-a"), "event#owner": inbox("owner", "job-a"), "event#linked": inbox("linked", "job-a"), "job-a": {"recovery_id": sv("owner"), "generation": nv("2"), "recovery_phase": sv("RESUMING")}}}
	db.values["event#selected"]["related_event_id"] = sv("linked")
	return NewRecoveryDiagnostics(db, "fencing", "recovery"), db, model.HoldStatus{EventID: "selected", JobID: "job-a", Generation: 1}
}
func TestRecoveryContextSeparatesCurrentOwnerAndExplicitLink(t *testing.T) {
	r, db, s := setupDiagnostics()
	got := r.Read(t.Context(), s)
	if got.CurrentOwnerStatus != "available" || got.CurrentOwner.ID != "owner" || got.RelatedRecovery.ID != "linked" || got.RelatedRecovery.RelocationRequest != "rr-linked" {
		t.Fatalf("%+v", got)
	}
	if got.CurrentOwner.Generation != 2 || got.CurrentOwner.Stage != "RESUMING" || db.calls > 5 {
		t.Fatalf("%+v / %d calls", got, db.calls)
	}
}
func TestRecoveryContextNeverInfersLinkFromOwner(t *testing.T) {
	r, db, s := setupDiagnostics()
	delete(db.values["event#selected"], "related_event_id")
	got := r.Read(t.Context(), s)
	if got.RelatedRecoveryID != "" || got.RelatedStatus != "not_recorded" || got.CurrentOwner == nil {
		t.Fatalf("%+v", got)
	}
}
func TestRecoveryContextRejectsCrossJobAndWrongGeneration(t *testing.T) {
	for _, wrongGeneration := range []bool{false, true} {
		r, db, s := setupDiagnostics()
		if wrongGeneration {
			s.Generation = 9
		} else {
			db.values["event#linked"] = inbox("linked", "different-job")
		}
		got := r.Read(t.Context(), s)
		if got.RelatedRecovery != nil || got.RelatedStatus != "identity_mismatch" {
			t.Fatalf("%+v", got)
		}
	}
}
func TestRecoveryContextFailedReadIsNotAnAbsentOwner(t *testing.T) {
	r, db, s := setupDiagnostics()
	db.fail = true
	got := r.Read(t.Context(), s)
	if got.CurrentOwnerStatus != "unavailable" || got.CurrentOwner != nil {
		t.Fatalf("%+v", got)
	}
}
func TestRecoveryContextDropsOwnerWhenItChangesDuringRead(t *testing.T) {
	r, db, s := setupDiagnostics()
	db.moved = true
	got := r.Read(t.Context(), s)
	if got.CurrentOwnerStatus != "changed" || got.CurrentOwner != nil || got.RelatedRecovery == nil {
		t.Fatalf("%+v", got)
	}
}
