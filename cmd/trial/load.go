package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"time"
)

const second = time.Second

type workload struct {
	horizon, drain, warm, period time.Duration
	start, span, interval        time.Duration
	outageAt, downtime           time.Duration
	reorder                      bool
}

func profile(load, strategy string, smoke bool) (workload, error) {
	w := workload{horizon: 300 * second, drain: 35 * second, warm: 15 * second, period: 5 * second, interval: 10 * time.Millisecond}
	if strategy == "A" {
		if (load != "r1" && load != "r100") || smoke {
			return w, errors.New("A requires a full r1 or r100 trial")
		}
		w.horizon, w.drain = 900*second, 185*second
	}
	switch load {
	case "idle":
		w.interval = 10 * second
	case "r1":
		w.interval = second
	case "r10":
		w.interval = 100 * time.Millisecond
	case "r100":
	case "r1000":
		w.interval = time.Millisecond
	case "burst":
		w.start, w.span, w.interval = 60*second, 30*second, 200*time.Microsecond
	case "reorder":
		w.reorder = true
	case "consumer":
		w.outageAt, w.downtime = 60*second, 60*second
	case "connector":
		if strategy != "E" {
			return w, errors.New("connector requires E")
		}
		w.outageAt, w.downtime, w.horizon = 60*second, 600*second, 780*second
	default:
		return w, fmt.Errorf("unknown workload %q", load)
	}
	if smoke {
		w.horizon, w.drain, w.warm, w.period = 13*second, 9*second, 2*second, second
		w.start, w.span, w.interval = 0, 0, 50*time.Millisecond
		if w.downtime > 0 {
			w.outageAt, w.downtime = 3*second, 3*second
			if load == "connector" {
				w.drain = 25 * second
			}
		}
	}
	if w.span == 0 {
		w.span = w.horizon
	}
	return w, nil
}

type arrival struct {
	at, hold time.Duration
	started  time.Time
	err      error
}

func (w workload) arrivals(round int) []arrival {
	rng := rand.New(rand.NewPCG(20261212, uint64(round)))
	stream := make([]arrival, w.span/w.interval)
	for i := range stream {
		stream[i].at = w.start + time.Duration(i)*w.interval + time.Duration(rng.Int64N(int64(w.interval)))
		if w.reorder && (i+1)%10 == 0 {
			stream[i].hold = time.Duration(1+(i/10)%5) * second
		}
	}
	return stream
}

func waitUntil(ctx context.Context, deadline time.Time) error {
	if delay := time.Until(deadline); delay > 0 {
		t := time.NewTimer(delay)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
		}
	}
	return ctx.Err()
}

type writers []*sql.Conn

func (pool *writers) prepare(ctx context.Context, source *sql.DB) error {
	for range 64 {
		conn, err := source.Conn(ctx)
		if err != nil {
			return err
		}
		*pool = append(*pool, conn)
	}
	return nil
}

func (pool *writers) close() {
	for _, c := range *pool {
		c.Close()
	}
}

func insert(ctx context.Context, conn *sql.Conn, hold time.Duration) error {
	const query = "INSERT INTO changes DEFAULT VALUES"
	if hold == 0 {
		_, err := conn.ExecContext(ctx, query)
		return err
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, query); err != nil {
		return err
	}
	if err := waitUntil(ctx, time.Now().Add(hold)); err != nil {
		return err
	}
	return tx.Commit()
}

type loadStats struct {
	Scheduled, Started, Acknowledged int
	P99StartDelayUS, MaxStartDelayUS int64
}

// Queue capacity covers even a fully stalled database. The producer only
// waits on the absolute arrival clock. Each worker owns one live connection.
func (pool writers) generate(ctx context.Context, start time.Time, w workload, stream []arrival) (loadStats, error) {
	ctx, cancel := context.WithDeadline(ctx, start.Add(w.horizon+10*second))
	defer cancel()
	queue := make(chan *arrival, len(stream))
	var wg sync.WaitGroup
	for _, conn := range pool {
		wg.Go(func() {
			for a := range queue {
				if ctx.Err() != nil {
					return
				}
				a.started = time.Now()
				a.err = insert(ctx, conn, a.hold)
			}
		})
	}
	for i := range stream {
		if waitUntil(ctx, start.Add(stream[i].at)) != nil {
			break
		}
		queue <- &stream[i]
	}
	close(queue)
	wg.Wait()
	s := loadStats{Scheduled: len(stream)}
	delays := make([]int64, 0, len(stream))
	var first error
	for _, a := range stream {
		if a.started.IsZero() {
			continue
		}
		s.Started++
		delays = append(delays, a.started.Sub(start.Add(a.at)).Microseconds())
		if a.err == nil {
			s.Acknowledged++
		} else if first == nil {
			first = a.err
		}
	}
	slices.Sort(delays)
	if len(delays) > 0 {
		s.P99StartDelayUS = rank(delays, 99)
		s.MaxStartDelayUS = delays[len(delays)-1]
	}
	switch {
	case ctx.Err() != nil:
		return s, ctx.Err()
	case first != nil:
		return s, first
	case s.Acknowledged != s.Scheduled:
		return s, errors.New("incomplete source writes")
	case s.P99StartDelayUS > 100000 || s.MaxStartDelayUS > 1000000:
		return s, errors.New("arrival deadline tolerance exceeded")
	}
	return s, nil
}
