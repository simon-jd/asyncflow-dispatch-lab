// Command selfcheck exercises the measurement path against an empty stack.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"asyncflow-dispatch-lab/internal/lab"
)

const delay = 250 * time.Millisecond

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
	fmt.Println("PASS: commit timestamps, injected delay, duplicate replay and missing change")
}

func run(ctx context.Context) error {
	db, err := lab.Open(ctx)
	if err != nil {
		return err
	}
	defer db.Close()

	source, err := db.Source.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer source.Rollback()
	var id, missing int64
	const insert = "INSERT INTO changes DEFAULT VALUES RETURNING change_id"
	if err := source.QueryRowContext(ctx, insert).Scan(&id); err != nil {
		return err
	}
	if err := source.QueryRowContext(ctx, insert).Scan(&missing); err != nil {
		return err
	}
	// Waiting before the source commit must be excluded.
	src, err := delayedCommit(source)
	if err != nil {
		return err
	}

	sink, err := db.Sink.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer sink.Rollback()
	const dispatch = "INSERT INTO instances VALUES (?) ON DUPLICATE KEY UPDATE change_id=change_id"
	if _, err := sink.ExecContext(ctx, dispatch, id); err != nil {
		return err
	}
	// Waiting after the instance insert but before its commit must be included.
	dst, err := delayedCommit(sink)
	if err != nil {
		return err
	}
	if _, err := db.Sink.ExecContext(ctx, dispatch, id); err != nil {
		return err
	}

	rows, err := db.Observe(ctx, filepath.Join(os.Getenv("LAB_DIR"), "mysql"))
	if err != nil {
		return err
	}
	if len(rows) != 2 {
		return fmt.Errorf("want two observations, got %d", len(rows))
	}
	for _, row := range rows {
		if !src.contains(row.SourceUS) {
			return errors.New("source timestamp outside COMMIT call")
		}
		latency, ok := row.Latency()
		switch row.ChangeID {
		case missing:
			if ok {
				return errors.New("undispatched change reported as dispatched")
			}
		case id:
			if !ok || !dst.contains(row.InstanceUS) {
				return errors.New("instance timestamp outside first COMMIT call")
			}
			if latency < delay || latency > time.Duration(dst.after-src.before)*time.Microsecond {
				return errors.New("latency inconsistent with injected delay")
			}
		default:
			return fmt.Errorf("unexpected change %d", row.ChangeID)
		}
	}
	return nil
}

type window struct{ before, after int64 }

func (w window) contains(us int64) bool { return w.before <= us && us <= w.after }

func delayedCommit(tx *sql.Tx) (window, error) {
	time.Sleep(delay)
	before := time.Now().UnixMicro()
	err := tx.Commit()
	return window{before, time.Now().UnixMicro()}, err
}
