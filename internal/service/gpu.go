package service

import (
	"context"
	"fmt"
	"github.com/DevOops-Team/Backend/internal/model"
)

func (s *JobService) AdminGPU(ctx context.Context) (model.GPUOverview, error) {
	if s.gpu == nil {
		return model.GPUOverview{}, upstream("GPU inventory unavailable", fmt.Errorf("not configured"))
	}
	result, err := s.gpu.Snapshot(ctx)
	if err != nil {
		return model.GPUOverview{}, upstream("GPU inventory unavailable", err)
	}
	return result, nil
}
