package lab

import (
	"context"
	"errors"
	"fmt"
	"time"
)

type Observation struct {
	ChangeID   int64
	SourceUS   int64 // PostgreSQL commit, Unix microseconds
	InstanceUS int64 // MySQL commit, or zero if still missing
}

func (o Observation) Latency() (time.Duration, bool) {
	if o.InstanceUS == 0 {
		return 0, false
	}
	return time.Duration(o.InstanceUS-o.SourceUS) * time.Microsecond, true
}

// Observe retains every source row, including changes that never reached MySQL.
// Call only after both sides have stopped writing.
func (db *Databases) Observe(ctx context.Context, mysqlDir string) ([]Observation, error) {
	// Rotate first. The active file has the BINLOG_IN_USE flag set and
	// cannot be validated like a closed file by the parser.
	if _, err := db.Sink.ExecContext(ctx, "FLUSH BINARY LOGS"); err != nil {
		return nil, fmt.Errorf("rotate binlog: %w", err)
	}
	commits, err := readCommits(mysqlDir)
	if err != nil {
		return nil, err
	}
	if err := db.checkInstances(ctx, commits); err != nil {
		return nil, err
	}
	rows, err := db.Source.QueryContext(ctx,
		"SELECT change_id, pg_xact_commit_timestamp(xmin) FROM changes")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Observation, 0, len(commits))
	for rows.Next() {
		var id int64
		var start time.Time
		if err := rows.Scan(&id, &start); err != nil {
			return nil, err
		}
		o := Observation{id, start.UnixMicro(), commits[id]}
		if o.InstanceUS != 0 && o.InstanceUS < o.SourceUS {
			return nil, fmt.Errorf("negative dispatch latency for %d", id)
		}
		out = append(out, o)
		delete(commits, id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(commits) != 0 {
		return nil, fmt.Errorf("%d instances without a source change", len(commits))
	}
	return out, nil
}

// Missing binlog data must not be misclassified as a missed dispatch.
func (db *Databases) checkInstances(ctx context.Context, commits map[int64]int64) error {
	rows, err := db.Sink.QueryContext(ctx, "SELECT change_id FROM instances")
	if err != nil {
		return err
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return err
		}
		if commits[id] == 0 {
			return fmt.Errorf("no binlog commit for instance %d", id)
		}
		n++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if n != len(commits) {
		return errors.New("binlog and instance table disagree")
	}
	return nil
}
