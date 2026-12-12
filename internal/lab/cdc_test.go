package lab

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type fakeKafka struct {
	records []*kgo.Record
	commit  func(*kgo.Record) error
}

func (f *fakeKafka) add(id int64) {
	f.records = append(f.records, &kgo.Record{
		Topic: Topic, Offset: int64(len(f.records)),
		Value: []byte(fmt.Sprintf(`{"op":"c","after":{"change_id":%d}}`, id)),
	})
}

func (f *fakeKafka) PollRecords(ctx context.Context, maxRecords int) kgo.Fetches {
	var part kgo.FetchPartition
	if len(f.records) == 0 {
		<-ctx.Done()
		part.Err = ctx.Err()
	} else {
		n := min(maxRecords, len(f.records))
		part.Records = f.records[:n]
		f.records = f.records[n:]
	}
	return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: Topic, Partitions: []kgo.FetchPartition{part}}}}}
}

func (f *fakeKafka) CommitRecords(ctx context.Context, records ...*kgo.Record) error {
	return f.commit(records[0])
}

func TestCDCWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var f fakeKafka
		for i := range BatchSize {
			f.add(int64(i%2 + 1))
		}
		f.add(1)
		f.add(3)
		var writes, commits int
		f.commit = func(r *kgo.Record) error {
			want := []int64{BatchSize - 1, BatchSize + 1}
			if writes != commits+1 || r.Offset != want[commits] {
				t.Fatalf("offset %d with %d writes and %d commits", r.Offset, writes, commits)
			}
			commits++
			if commits == 2 {
				cancel()
			}
			return nil
		}
		err := consume(ctx, &f, func(_ context.Context, ids []int64) error {
			want := [][]int64{{1, 2}, {1, 3}}
			elapsed := time.Since(start)
			if !slices.Equal(ids, want[writes]) || elapsed != time.Duration(writes)*5*time.Second {
				t.Fatalf("batch %d: got %v at %v", writes, ids, elapsed)
			}
			writes++
			return nil
		})
		if !errors.Is(err, context.Canceled) || commits != 2 {
			t.Fatalf("commits=%d err=%v", commits, err)
		}
	})
}

func TestCDCNoAckOnError(t *testing.T) {
	for _, malformed := range []bool{false, true} {
		t.Run(fmt.Sprintf("malformed=%v", malformed), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var f fakeKafka
				f.add(4)
				if malformed {
					f.add(0)
				}
				f.commit = func(*kgo.Record) error {
					t.Fatal("acknowledged an uncommitted batch")
					return nil
				}
				fail := errors.New("sink failed")
				err := consume(t.Context(), &f, func(context.Context, []int64) error {
					if malformed {
						t.Fatal("wrote a malformed batch")
					}
					return fail
				})
				if err == nil || errors.Is(err, fail) == malformed {
					t.Fatalf("unexpected error: %v", err)
				}
			})
		})
	}
}
