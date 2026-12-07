package service

import (
	"context"
	"sort"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
)

// LossReader reads one generation's loss curve between two times, in time order, with its source
// (repository.LossMetrics, Mimir).
type LossReader interface {
	Generation(ctx context.Context, jobID string, gen int, start, end time.Time) ([]model.LossPoint, string, error)
}

// lossAfterEnd keeps the last scrape after a generation ended (scrape interval 15s).
const lossAfterEnd = time.Minute

// Loss returns the job's step-loss moving-average curve for the job screen (GPU-367). Each generation
// is read over its own run (from submission or start to just after its end, or now). A resumed
// generation repeats the steps after its approved checkpoint: the later generation's value wins.
func (s *JobService) Loss(ctx context.Context, id string) (model.LossHistory, error) {
	if !validJobID.MatchString(id) {
		return model.LossHistory{}, invalid("invalid job id")
	}
	out := model.LossHistory{Source: model.LossSourceNone, Points: []model.LossPoint{}}
	if s.loss == nil {
		return out, nil
	}
	runs, _, err := s.records.History(ctx, id)
	if err != nil {
		return model.LossHistory{}, upstream("job history", err)
	}
	sort.SliceStable(runs, func(i, j int) bool { return runs[i].Generation < runs[j].Generation })
	now := s.cfg.Now()
	byStep := map[int64]float64{}
	fallback := false
	for _, r := range runs {
		start, end, ok := runWindow(r, now)
		if !ok {
			continue
		}
		points, source, err := s.loss.Generation(ctx, id, r.Generation, start, end)
		if err != nil {
			return model.LossHistory{}, upstream("loss metrics", err)
		}
		fallback = fallback || (source == model.LossSourceTimeAverage && len(points) > 0)
		for _, p := range points {
			byStep[p.Step] = p.Loss
		}
	}
	for step, loss := range byStep {
		out.Points = append(out.Points, model.LossPoint{Step: step, Loss: loss})
	}
	sort.Slice(out.Points, func(i, j int) bool { return out.Points[i].Step < out.Points[j].Step })
	switch {
	case len(out.Points) == 0:
	case fallback:
		out.Source = model.LossSourceTimeAverage
	default:
		out.Source = model.LossSourceStepAverage
	}
	return out, nil
}

func runWindow(r model.RunRecord, now time.Time) (start, end time.Time, ok bool) {
	first := r.SubmittedAt
	if first == nil {
		first = r.StartedAt
	}
	if first == nil {
		return start, end, false
	}
	end = now
	if r.EndedAt != nil && r.EndedAt.Add(lossAfterEnd).Before(now) {
		end = r.EndedAt.Add(lossAfterEnd)
	}
	return *first, end, end.After(*first)
}
