package service

import (
	"context"
	"errors"
	"fmt"

	"github.com/DevOops-Team/Backend/internal/model"
)

func (s *JobService) AdminGPU(ctx context.Context, cluster string) (model.GPUOverview, error) {
	if s.gpu == nil {
		return model.GPUOverview{}, upstream("GPU inventory unavailable", fmt.Errorf("not configured"))
	}
	result, err := s.gpu.Snapshot(ctx, cluster)
	if errors.Is(err, model.ErrNotFound) {
		return model.GPUOverview{}, invalid("unknown GPU cluster")
	}
	if err != nil {
		return model.GPUOverview{}, upstream("GPU inventory unavailable", err)
	}
	return result, nil
}
