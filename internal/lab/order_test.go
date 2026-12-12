//go:build integration

package lab

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func openStack(t *testing.T) (context.Context, *Databases) {
	t.Helper()
	if os.Getenv("LAB_DIR") == "" {
		t.Skip("requires an empty scripts/with-stack project")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	t.Cleanup(cancel)
	db, err := Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return ctx, db
}

// Hold the first transaction open across the second commit and first poll.
// This forces the ordering without relying on sleeps or scheduler timing.
func outOfOrder(t *testing.T, ctx context.Context, db *Databases, between func()) (int64, int64) {
	t.Helper()
	tx, err := db.Source.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	const insert = "INSERT INTO changes DEFAULT VALUES RETURNING change_id"
	var low, high int64
	if err := tx.QueryRowContext(ctx, insert).Scan(&low); err != nil {
		t.Fatal(err)
	}
	if err := db.Source.QueryRowContext(ctx, insert).Scan(&high); err != nil {
		t.Fatal(err)
	}
	if low >= high {
		t.Fatalf("expected increasing IDs, got %d, %d", low, high)
	}
	between()
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	return low, high
}

func TestNaiveOrder(t *testing.T) { checkPollOrder(t, Naive, 1, 0, "changes_pkey") }
func TestSafeOrder(t *testing.T)  { checkPollOrder(t, Safe, 0, 2, "changes_by_writer") }

func checkPollOrder(t *testing.T, mode Watermark, before, after int, index string) {
	ctx, db := openStack(t)
	p, err := NewPoller(ctx, db, mode)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	plan, err := p.Explain(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "using "+index) || !strings.Contains(plan, "Index Cond:") {
		t.Fatalf("expected a range scan on %s, got %s", index, plan)
	}
	t.Log(plan)
	poll := func(want int) {
		t.Helper()
		if n, err := p.Poll(ctx); err != nil || n != want {
			t.Fatalf("poll: got %d, %v, want %d", n, err, want)
		}
	}
	low, high := outOfOrder(t, ctx, db, func() { poll(before) })
	poll(after)
	poll(0)
	checkInstances(t, ctx, db, low, high, mode == Safe)
}

func checkInstances(t *testing.T, ctx context.Context, db *Databases, low, high int64, wantBoth bool) {
	t.Helper()
	obs, err := db.Observe(ctx, filepath.Join(os.Getenv("LAB_DIR"), "mysql"))
	if err != nil {
		t.Fatal(err)
	}
	if len(obs) != 2 {
		t.Fatalf("got %d changes, want 2", len(obs))
	}
	for _, o := range obs {
		_, dispatched := o.Latency()
		if (o.ChangeID != low && o.ChangeID != high) || dispatched != (wantBoth || o.ChangeID == high) {
			t.Fatalf("unexpected instance for change %d: dispatched=%v", o.ChangeID, dispatched)
		}
		t.Logf("id=%d dispatched=%v", o.ChangeID, dispatched)
	}
}
