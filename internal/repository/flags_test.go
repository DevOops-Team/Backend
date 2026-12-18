package repository

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/Unleash/unleash-go-sdk/v5/api"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func TestNewFlagsWithoutURLOrTokenIsDisabled(t *testing.T) {
	for _, c := range [][2]string{{"", "t"}, {"http://unleash:4242/api", ""}} {
		if f, err := NewFlags(c[0], c[1]); f != nil || err != nil {
			t.Errorf("NewFlags(%q, %q) = %v, %v; want nil", c[0], c[1], f, err)
		}
	}
	if _, ok := (*Flags)(nil).Assign("j1", ""); ok {
		t.Error("nil flags must report unavailable")
	}
}

// ADR-55: the recovery controller registers job#ID.ff_test from job.submitted.
func TestSubmittedPayloadCarriesTheTestName(t *testing.T) {
	_, body, _ := submittedRecord(model.SubmittedEvent{JobID: "x", Generation: 1, FFTest: "straggler-v2"})
	var got struct {
		Payload map[string]any `json:"payload"`
	}
	_ = json.Unmarshal(body, &got)
	if got.Payload["ff_test"] != "straggler-v2" {
		t.Errorf("payload.ff_test = %v", got.Payload["ff_test"])
	}
	_, body, _ = submittedRecord(model.SubmittedEvent{JobID: "x", Generation: 1})
	got.Payload = nil
	_ = json.Unmarshal(body, &got)
	if _, ok := got.Payload["ff_test"]; ok {
		t.Error("ordinary jobs must not carry ff_test")
	}
}

func TestLastRecoveryCriteria(t *testing.T) {
	event := &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{"job_id": sv("j1"), "event_id": sv("e1")}}
	criteria := &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
		"recovery.straggler_policy": sv("candidate"), "recovery.bogus": sv("maybe")}}
	ctx := context.Background()

	db := &diagnosticDB{values: map[string]map[string]types.AttributeValue{
		"j1": {"recovery_id": sv("e1")}, "event#e1": {"event": event, "criteria": criteria}}}
	use, status := NewRecoveryDiagnostics(db, "fence", "recovery").LastRecoveryCriteria(ctx, "j1")
	if status != "available" || use.RecoveryID != "e1" || len(use.Criteria) != 1 || use.Criteria["recovery.straggler_policy"] != "candidate" {
		t.Fatalf("got %s %+v", status, use)
	}

	for name, c := range map[string]struct {
		values map[string]map[string]types.AttributeValue
		fail   bool
		want   string
	}{
		"no fencing item":        {values: map[string]map[string]types.AttributeValue{}, want: "no_recovery"},
		"no recovery yet":        {values: map[string]map[string]types.AttributeValue{"j1": {"generation": nv("1")}}, want: "no_recovery"},
		"recovery before ADR-55": {values: map[string]map[string]types.AttributeValue{"j1": {"recovery_id": sv("e1")}, "event#e1": {"event": event}}, want: "not_recorded"},
		"another job's recovery": {values: map[string]map[string]types.AttributeValue{"j1": {"recovery_id": sv("e1")}, "event#e1": {"event": &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{"job_id": sv("j2"), "event_id": sv("e1")}}}}, want: "identity_mismatch"},
		"table not readable":     {fail: true, want: "unavailable"},
	} {
		t.Run(name, func(t *testing.T) {
			db := &diagnosticDB{values: c.values, fail: c.fail}
			if use, status := NewRecoveryDiagnostics(db, "fence", "recovery").LastRecoveryCriteria(ctx, "j1"); status != c.want || use != nil {
				t.Errorf("got %s %+v, want %s", status, use, c.want)
			}
		})
	}
}

// GPU-439: read a variant the way the recovery controller does.
func TestCriterionOf(t *testing.T) {
	cases := []struct {
		v    *api.Variant
		want string
	}{
		{nil, model.CriterionBaseline},
		{&api.Variant{Name: "disabled", FeatureEnabled: false}, model.CriterionBaseline},
		{&api.Variant{Name: "disabled", FeatureEnabled: true}, model.CriterionCandidate},
		{&api.Variant{Name: "fast", Enabled: true, FeatureEnabled: true}, "fast"},
		{&api.Variant{Name: "Bad Name", Enabled: true, FeatureEnabled: true}, model.CriterionBaseline},
	}
	for _, c := range cases {
		if got := criterionOf(c.v); got != c.want {
			t.Errorf("%+v: got %s want %s", c.v, got, c.want)
		}
	}
}
