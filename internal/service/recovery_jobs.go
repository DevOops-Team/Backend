package service

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/DevOops-Team/Backend/internal/model"
)

type recoveryJobRecords interface {
	RecoveryJobs(context.Context, model.RecoveryJobQuery) (model.RecoveryJobPage, error)
	RecoveryCounts(context.Context, model.RecoveryJobQuery) (model.RecoveryJobCounts, error)
	RecoveryHistory(context.Context, string) (model.IncidentPage, error)
}

func (s *JobService) AdminRecoveryJobs(ctx context.Context, query model.RecoveryJobQuery, view, key string) (any, error) {
	if len(query.JobID) > 128 || query.JobID != "" && !validJobID.MatchString(query.JobID) ||
		query.Offset < 0 || query.Offset%100 != 0 ||
		!query.Until.IsZero() && query.From.After(query.Until) {
		return nil, invalid("invalid recovery job query")
	}
	records, ok := s.records.(recoveryJobRecords)
	if !ok {
		return nil, upstream("recovery job data unavailable", fmt.Errorf("no data database"))
	}
	var result any
	var err error
	switch view {
	case "", "jobs":
		result, err = records.RecoveryJobs(ctx, query)
	case "counts":
		result, err = records.RecoveryCounts(ctx, query)
	case "history":
		if len(key) > 512 || !strings.HasPrefix(key, "job:") && !strings.HasPrefix(key, "event:") {
			return nil, invalid("invalid recovery record key")
		}
		result, err = records.RecoveryHistory(ctx, key)
	default:
		return nil, invalid("invalid recovery job view")
	}
	if errors.Is(err, model.ErrNotFound) {
		return nil, notFound("recovery record not found")
	}
	if err != nil {
		return nil, upstream("recovery job data unavailable", err)
	}
	return result, nil
}
