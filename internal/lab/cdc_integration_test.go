//go:build integration

package lab

import (
	"context"
	"errors"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

type observedConsumer struct {
	*kgo.Client
	acked chan int64
}

func (c observedConsumer) CommitRecords(ctx context.Context, records ...*kgo.Record) error {
	if err := c.Client.CommitRecords(ctx, records...); err != nil {
		return err
	}
	select {
	case c.acked <- records[len(records)-1].Offset:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestCDCOrder(t *testing.T) {
	ctx, db := openStack(t)
	if err := db.StartConnector(ctx); err != nil {
		t.Fatal(err)
	}
	cdc, err := NewCDC(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	defer cdc.Close()
	run, stop := context.WithCancel(ctx)
	defer stop()
	client := observedConsumer{cdc.client, make(chan int64)}
	result := make(chan error, 1)
	go func() { result <- consume(run, client, db.dispatch) }()
	ack := func(want int64) {
		t.Helper()
		select {
		case err := <-result:
			t.Fatalf("consumer stopped: %v", err)
		case offset := <-client.acked:
			if offset != want {
				t.Fatalf("got offset %d, want %d", offset, want)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	var first int64
	low, high := outOfOrder(t, ctx, db, func() {
		ack(0)
		if err := db.Sink.QueryRowContext(ctx, "SELECT change_id FROM instances").Scan(&first); err != nil {
			t.Fatal(err)
		}
	})
	if first != high {
		t.Fatalf("first instance %d, want %d", first, high)
	}
	ack(1)
	stop()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("consumer shutdown: %v", err)
	}
	checkInstances(t, ctx, db, low, high, true)
}
