package lab

import (
	"context"
	"fmt"
	"time"
)

func (p *Poller) Run(ctx context.Context, strategy string) error {
	return runPolling(ctx, strategy, p.Poll)
}

func runPolling(ctx context.Context, strategy string, poll func(context.Context) (int, error)) error {
	var interval time.Duration
	switch strategy {
	case "A":
		interval = 180 * time.Second
	case "B":
		interval = 5 * time.Second
	case "C", "D":
		interval = time.Second
	default:
		return fmt.Errorf("unknown polling strategy %q", strategy)
	}

	// Keep a fixed cadence when there is work to do. A slow poll may skip
	// ticks but never overlaps the next one.
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			n, err := poll(ctx)
			if err != nil {
				return err
			}
			if strategy == "D" {
				next := min(2*interval, 30*time.Second)
				if n > 0 {
					next = max(interval/2, 200*time.Millisecond)
				}
				if next != interval {
					interval = next
					ticker.Reset(interval)
				}
			}
		}
	}
}
