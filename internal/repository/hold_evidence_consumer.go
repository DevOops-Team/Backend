package repository

import (
	"context"
	"errors"
	"github.com/twmb/franz-go/pkg/kgo"
	"log/slog"
	"strings"
	"time"
)

type EvidenceResultHandler func(context.Context, string, []byte) error

func processEvidenceRecord(ctx context.Context, record *kgo.Record, apply EvidenceResultHandler,
	commit func(context.Context, ...*kgo.Record) error) error {
	operation, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := apply(operation, string(record.Key), record.Value); err != nil {
		if !errors.Is(err, ErrInvalidEvidenceResult) {
			return err
		}
		slog.Warn("hold evidence result rejected", "topic", record.Topic, "partition", record.Partition, "offset", record.Offset)
	}
	return commit(operation, record) // Persist or deliberately reject BEFORE offset commit.
}

// ConsumeHoldEvidenceResults runs independently of HTTP. Replicas share the group.
// On a storage/commit failure close WITHOUT committing and resume the last durable
// offset. Conditional feedback writes make duplicates and leader changes harmless.
func ConsumeHoldEvidenceResults(ctx context.Context, brokers, topic, group string, apply EvidenceResultHandler) {
	for ctx.Err() == nil {
		client, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...),
			kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic), kgo.DisableAutoCommit(),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.BlockRebalanceOnPoll())
		if err == nil {
			err = consumeEvidenceSession(ctx, client, apply)
			client.AllowRebalance()
			client.Close()
		}
		if ctx.Err() != nil {
			return
		}
		slog.Warn("hold evidence result consumer retry", "error", err)
		timer := time.NewTimer(2 * time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func consumeEvidenceSession(ctx context.Context, client *kgo.Client, apply EvidenceResultHandler) error {
	for ctx.Err() == nil {
		fetches := client.PollRecords(ctx, 1)
		if errs := fetches.Errors(); len(errs) > 0 {
			return errs[0].Err
		}
		for _, record := range fetches.Records() {
			if err := processEvidenceRecord(ctx, record, apply, client.CommitRecords); err != nil {
				return err
			}
		}
		client.AllowRebalance()
	}
	return ctx.Err()
}
