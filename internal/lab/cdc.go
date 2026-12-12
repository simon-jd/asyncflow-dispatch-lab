package lab

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	Topic       = "dispatch.public.changes"
	Group       = "dispatch-instances"
	MergeWindow = 5 * time.Second
)

type CDC struct {
	db     *Databases
	client *kgo.Client
}

// NewCDC joins the single-consumer group. Restarting the consumer must not
// reinstall the connector or move past any unwritten batch.
func NewCDC(ctx context.Context, db *Databases) (*CDC, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers("127.0.0.1:27402"),
		kgo.ConsumerGroup(Group),
		kgo.ConsumeTopics(Topic),
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.DisableAutoCommit(),
		kgo.FetchMaxBytes(1<<20),
		kgo.FetchMaxPartitionBytes(1<<20),
	)
	if err != nil {
		return nil, err
	}
	// Set up one partition before the first change, including on idle runs.
	req := kmsg.NewPtrCreateTopicsRequest()
	topic := kmsg.NewCreateTopicsRequestTopic()
	topic.Topic, topic.NumPartitions, topic.ReplicationFactor = Topic, 1, 1
	req.Topics = append(req.Topics, topic)
	resp, err := req.RequestWith(ctx, client)
	if err == nil {
		if len(resp.Topics) != 1 {
			err = errors.New("missing topic creation response")
		} else {
			err = kerr.ErrorForCode(resp.Topics[0].ErrorCode)
		}
	}
	if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
		client.Close()
		return nil, fmt.Errorf("create change topic: %w", err)
	}
	return &CDC{db: db, client: client}, nil
}

func (c *CDC) Close() { c.client.Close() }

func (c *CDC) Run(ctx context.Context) error {
	return consume(ctx, c.client, c.db.dispatch)
}

type consumer interface {
	PollRecords(context.Context, int) kgo.Fetches
	CommitRecords(context.Context, ...*kgo.Record) error
}

// Bound each window by input records (including duplicates). A full batch
// flushes early without moving the next five-second boundary. Only one
// partition is used, so acknowledging its last record covers the whole batch.
func consume(ctx context.Context, client consumer, write func(context.Context, []int64) error) error {
	ids := make([]int64, 0, BatchSize)
	seen := make(map[int64]bool, BatchSize)
	var last *kgo.Record
	count := 0
	deadline := time.Now().Add(MergeWindow)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if count == BatchSize || !time.Now().Before(deadline) {
			if last != nil {
				if err := write(ctx, ids); err != nil {
					return err
				}
				if err := client.CommitRecords(ctx, last); err != nil {
					return fmt.Errorf("commit consumer offset: %w", err)
				}
				ids, count, last = ids[:0], 0, nil
				clear(seen)
			}
			if now := time.Now(); !now.Before(deadline) {
				deadline = deadline.Add((now.Sub(deadline)/MergeWindow + 1) * MergeWindow)
			}
		}
		wait, cancel := context.WithDeadline(ctx, deadline)
		fetches := client.PollRecords(wait, BatchSize-count)
		cancel()
		if err := fetches.Err(); err != nil {
			if errors.Is(err, context.DeadlineExceeded) && !time.Now().Before(deadline) {
				continue
			}
			return fmt.Errorf("fetch changes: %w", err)
		}
		for _, r := range fetches.Records() {
			var event struct {
				Op    string
				After struct {
					ID int64 `json:"change_id"`
				}
			}
			if r.Topic != Topic || r.Partition != 0 || json.Unmarshal(r.Value, &event) != nil ||
				event.Op != "c" || event.After.ID <= 0 {
				return fmt.Errorf("unexpected change event at partition %d offset %d", r.Partition, r.Offset)
			}
			id := event.After.ID
			if !seen[id] {
				ids = append(ids, id)
				seen[id] = true
			}
			count++
			last = r
		}
	}
}
