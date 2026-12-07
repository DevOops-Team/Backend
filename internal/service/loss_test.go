package service

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
)

type lossCall struct {
	gen        int
	start, end time.Time
}

type fakeLoss struct {
	calls  *[]lossCall
	points map[int][]model.LossPoint
	source map[int]string
	err    error
}

func (f fakeLoss) Generation(_ context.Context, _ string, gen int, start, end time.Time) ([]model.LossPoint, string, error) {
	if f.calls != nil {
		*f.calls = append(*f.calls, lossCall{gen, start, end})
	}
	src := f.source[gen]
	if src == "" {
		src = model.LossSourceStepAverage
	}
	return f.points[gen], src, f.err
}

func at(min int) *time.Time { t := time.Date(2026, 12, 7, 0, min, 0, 0, time.UTC); return &t }

// 세대마다 자기 실행 구간만 읽는다: 세대 사이가 며칠 떨어져도 해상도가 거칠어지지 않게.
func TestLossReadsEachGenerationOverItsOwnRun(t *testing.T) {
	now := *at(50)
	var calls []lossCall
	s := NewJobService(Config{Now: func() time.Time { return now }}, Deps{
		Records: fakeRecords{runs: []model.RunRecord{
			{Generation: 2, StartedAt: at(30)},                                     // 진행 중: 지금까지
			{Generation: 1, SubmittedAt: at(0), StartedAt: at(2), EndedAt: at(20)}, // 끝남: 끝난 뒤 1분까지
			{Generation: 3}, // 아직 시작 전: 안 읽음
		}},
		Loss: fakeLoss{calls: &calls},
	})
	if _, err := s.Loss(context.Background(), "0b7d5262"); err != nil {
		t.Fatal(err)
	}
	want := []lossCall{{1, *at(0), at(20).Add(time.Minute)}, {2, *at(30), now}}
	if fmt.Sprint(calls) != fmt.Sprint(want) {
		t.Fatalf("calls %v, want %v", calls, want)
	}
}

// 재개한 세대는 승인본 다음 step부터 다시 센다: 겹치는 step은 나중 세대 값, 결과는 step 순서.
func TestLossLaterGenerationWinsOverlappingSteps(t *testing.T) {
	s := NewJobService(Config{Now: func() time.Time { return *at(50) }}, Deps{
		Records: fakeRecords{runs: []model.RunRecord{{Generation: 1, StartedAt: at(0), EndedAt: at(10)}, {Generation: 2, StartedAt: at(20)}}},
		Loss: fakeLoss{points: map[int][]model.LossPoint{
			1: {{Step: 10, Loss: 9}, {Step: 20, Loss: 8}, {Step: 30, Loss: 7}},
			2: {{Step: 20, Loss: 6}, {Step: 40, Loss: 5}},
		}, source: map[int]string{1: model.LossSourceTimeAverage}},
	})
	got, err := s.Loss(context.Background(), "0b7d5262")
	if err != nil {
		t.Fatal(err)
	}
	want := []model.LossPoint{{Step: 10, Loss: 9}, {Step: 20, Loss: 6}, {Step: 30, Loss: 7}, {Step: 40, Loss: 5}}
	if got.Source != model.LossSourceTimeAverage || fmt.Sprint(got.Points) != fmt.Sprint(want) {
		t.Fatalf("got %+v", got)
	}
}

func TestLossWithoutRunsOrMetricsIsEmpty(t *testing.T) {
	running := fakeRecords{runs: []model.RunRecord{{Generation: 1, StartedAt: at(0)}}}
	for name, s := range map[string]*JobService{
		"no runs":    NewJobService(Config{}, Deps{Records: fakeRecords{}, Loss: fakeLoss{}}),
		"no metrics": NewJobService(Config{}, Deps{Records: running}),
		"no samples": NewJobService(Config{}, Deps{Records: running, Loss: fakeLoss{}}),
	} {
		got, err := s.Loss(context.Background(), "0b7d5262")
		if err != nil || got.Source != model.LossSourceNone || got.Points == nil || len(got.Points) != 0 {
			t.Fatalf("%s: %+v %v", name, got, err)
		}
	}
}

func TestLossErrors(t *testing.T) {
	s := NewJobService(Config{}, Deps{Records: fakeRecords{}, Loss: fakeLoss{}})
	if _, err := s.Loss(context.Background(), "../x"); kindOf(err) != KindInvalid {
		t.Fatalf("invalid id: %v", err)
	}
	s = NewJobService(Config{}, Deps{Records: fakeRecords{runs: []model.RunRecord{{Generation: 1, StartedAt: at(0)}}},
		Loss: fakeLoss{err: errors.New("mimir down")}})
	if _, err := s.Loss(context.Background(), "0b7d5262"); kindOf(err) != KindUpstream {
		t.Fatalf("metrics down: %v", err)
	}
}
