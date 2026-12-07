package service

import (
	"context"

	"github.com/DevOops-Team/Backend/internal/model"
)

// Timeline returns what the user sees of the job's life (GPU-368): start, stop, restart, resume, completion and
// training failures, oldest first. The collector already picked the entries (Data db/017).
func (s *JobService) Timeline(ctx context.Context, id string) ([]model.TimelineEntry, error) {
	if !validJobID.MatchString(id) {
		return nil, invalid("invalid job id")
	}
	entries, err := s.records.Timeline(ctx, id)
	if err != nil {
		return nil, upstream("job timeline", err)
	}
	if entries == nil {
		entries = []model.TimelineEntry{}
	}
	return entries, nil
}
