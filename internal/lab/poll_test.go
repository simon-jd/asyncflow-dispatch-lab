package lab

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestPollingCadence(t *testing.T) {
	for strategy, intervals := range map[string][]int{
		"A": {180000, 180000, 180000},
		"B": {5000, 5000, 5000},
		"C": {1000, 1000, 1000},
		"D": {1000, 500, 250, 200, 200, 400, 800, 1600, 3200, 6400, 12800, 25600, 30000, 30000},
	} {
		t.Run(strategy, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				at := time.Now()
				calls := 0
				err := runPolling(ctx, strategy, func(context.Context) (int, error) {
					if calls >= len(intervals) {
						t.Fatal("poll after cancellation")
					}
					if got := time.Since(at); got != time.Duration(intervals[calls])*time.Millisecond {
						t.Fatalf("poll %d after %v, want %d ms", calls, got, intervals[calls])
					}
					at = time.Now()
					calls++
					if calls == len(intervals) {
						cancel()
					}
					if calls <= 4 {
						return 1, nil
					}
					return 0, nil
				})
				if !errors.Is(err, context.Canceled) || calls != len(intervals) {
					t.Fatalf("calls=%d err=%v", calls, err)
				}
			})
		})
	}
}

func TestWatermarkAfterSinkError(t *testing.T) {
	for _, mode := range []Watermark{Naive, Safe} {
		t.Run(string(mode), func(t *testing.T) {
			src, pg, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer src.Close()
			dst, my, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer dst.Close()
			pg.ExpectExec("SET enable_seqscan").WillReturnResult(sqlmock.NewResult(0, 0))
			p, err := NewPoller(t.Context(), &Databases{src, dst}, mode)
			if err != nil {
				t.Fatal(err)
			}
			// The second batch fails in the middle of a multi-row source
			// transaction. Retrying must start just after the first batch.
			expectRead := func(after int64) {
				var rows *sqlmock.Rows
				if mode == Safe {
					xid := "0"
					if after != 0 {
						xid = "4294967312"
					}
					rows = sqlmock.NewRows([]string{"change_id", "writer"})
					pg.ExpectQuery("SELECT .*writer_xid < pg_snapshot_xmin.*ORDER BY writer_xid, change_id").
						WithArgs(xid, after).WillReturnRows(rows)
				} else {
					rows = sqlmock.NewRows([]string{"change_id"})
					pg.ExpectQuery("SELECT change_id FROM changes WHERE change_id > .* ORDER BY change_id").
						WithArgs(after).WillReturnRows(rows)
				}
				for id := after + 1; id <= BatchSize+1; id++ {
					if mode == Safe {
						rows.AddRow(id, "4294967312")
					} else {
						rows.AddRow(id)
					}
				}
			}
			expectRead(0)
			expectRead(BatchSize)
			pg.ExpectExec("RESET enable_seqscan").WillReturnResult(sqlmock.NewResult(0, 0))
			fail := errors.New("sink unavailable")
			my.ExpectExec("INSERT INTO instances").WillReturnResult(sqlmock.NewResult(0, BatchSize))
			my.ExpectExec("INSERT INTO instances").WithArgs(BatchSize + 1).WillReturnError(fail)
			my.ExpectExec("INSERT INTO instances").WithArgs(BatchSize + 1).WillReturnResult(sqlmock.NewResult(0, 1))
			if n, err := p.Poll(t.Context()); n != BatchSize || !errors.Is(err, fail) {
				t.Fatalf("first poll: n=%d err=%v", n, err)
			}
			if n, err := p.Poll(t.Context()); n != 1 || err != nil {
				t.Fatalf("retry: n=%d err=%v", n, err)
			}
			if err := errors.Join(p.Close(), pg.ExpectationsWereMet(), my.ExpectationsWereMet()); err != nil {
				t.Fatal(err)
			}
		})
	}
}
