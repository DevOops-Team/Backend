package service

import (
	"context"
	"fmt"
	"strconv"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/DevOops-Team/Backend/internal/service/jobspec"
)

func (s *JobService) bindJobSet(ctx context.Context, id string, gen int, name string, created *unstructured.Unstructured) error {
	if created == nil || created.GetName() != name || created.GetUID() == "" ||
		created.GetDeletionTimestamp() != nil || created.GetLabels()[model.JobIDLabel] != id ||
		created.GetLabels()[model.GenerationLabel] != strconv.Itoa(gen) || created.GetAnnotations()[jobspec.IdentityTokenAnnotation] == "" {
		return &Error{Kind: KindUpstream, Code: "IDENTITY_RECORD_FAILED", Msg: "JobSet creation response has no matching UID and identity gate"}
	}
	if err := s.fencing.RecordJobSet(ctx, id, gen, name, string(created.GetUID()), created.GetAnnotations()[jobspec.IdentityTokenAnnotation]); err != nil {
		// Keep the gated JobSet. Restart retries retrieve its actual UID/token, including after an ambiguous timeout.
		return &Error{Kind: KindUpstream, Code: "IDENTITY_RECORD_FAILED", Msg: fmt.Sprintf("record JobSet identity failed: %v", err), Err: err}
	}
	return nil
}
