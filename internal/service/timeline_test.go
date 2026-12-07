package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
)

type timelineRecords struct {
	fakeRecords
	entries []model.TimelineEntry
	err     error
}

func (f timelineRecords) Timeline(context.Context, string) ([]model.TimelineEntry, error) {
	return f.entries, f.err
}

func TestTimelineReturnsTheRecordedEntries(t *testing.T) {
	at := time.Date(2026, 12, 4, 5, 42, 0, 0, time.UTC)
	step := int64(22200)
	want := []model.TimelineEntry{
		{Time: at, Generation: 1, Kind: model.TimelineStarted, Cluster: "eks-a"},
		{Time: at.Add(time.Hour), Generation: 2, Kind: model.TimelineResumed, FromStep: &step},
	}
	s := NewJobService(Config{}, Deps{Records: timelineRecords{entries: want}})
	got, err := s.Timeline(context.Background(), "0b7d5262")
	if err != nil || len(got) != 2 || got[1].FromStep == nil || *got[1].FromStep != step {
		t.Fatalf("got %+v %v", got, err)
	}
}

// 기록이 없어도 화면이 null이 아닌 빈 배열을 받는다.
func TestTimelineWithoutRecordsIsAnEmptyList(t *testing.T) {
	s := NewJobService(Config{}, Deps{Records: timelineRecords{}})
	got, err := s.Timeline(context.Background(), "0b7d5262")
	if err != nil || got == nil || len(got) != 0 {
		t.Fatalf("got %#v %v", got, err)
	}
}

func TestTimelineErrors(t *testing.T) {
	s := NewJobService(Config{}, Deps{Records: timelineRecords{err: errors.New("db down")}})
	if _, err := s.Timeline(context.Background(), "../x"); kindOf(err) != KindInvalid {
		t.Fatalf("invalid id: %v", err)
	}
	if _, err := s.Timeline(context.Background(), "0b7d5262"); kindOf(err) != KindUpstream {
		t.Fatalf("db down: %v", err)
	}
}
