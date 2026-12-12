package lab

import (
	"errors"
	"fmt"
	"path/filepath"

	"github.com/go-mysql-org/go-mysql/replication"
)

// Each run starts with an empty sink. Read its local binlogs after writers stop.
func readCommits(dir string) (map[int64]int64, error) {
	files, err := filepath.Glob(filepath.Join(dir, "dispatch-bin.[0-9]*"))
	if err != nil {
		return nil, err
	}
	if len(files) < 2 {
		return nil, errors.New("no closed MySQL binlogs")
	}
	log := commitLog{commits: make(map[int64]int64)}
	// Glob sorts the zero-padded sequence numbers. Only the last file is active.
	for _, path := range files[:len(files)-1] {
		parser := replication.NewBinlogParser()
		parser.SetVerifyChecksum(true)
		if err := parser.ParseFile(path, 4, log.accept); err != nil {
			return nil, fmt.Errorf("parse %s: %w", filepath.Base(path), err)
		}
		if len(log.pending) != 0 {
			return nil, errors.New("incomplete instance transaction")
		}
	}
	return log.commits, nil
}

type commitLog struct {
	commits map[int64]int64 // change ID -> Unix microseconds
	at      int64
	pending []int64
}

// Only count rows of a committed InnoDB transaction. A batch shares one GTID
// timestamp. Replaying a duplicate key with a no-op update adds no row event.
func (log *commitLog) accept(event *replication.BinlogEvent) error {
	switch data := event.Event.(type) {
	case *replication.GTIDEvent:
		if len(log.pending) != 0 {
			return errors.New("missing XID before next GTID")
		}
		log.at = int64(data.ImmediateCommitTimestamp)
	case *replication.RowsEvent:
		if string(data.Table.Schema) != "dispatch" || string(data.Table.Table) != "instances" {
			return nil
		}
		if log.at <= 0 || event.Header.EventType != replication.WRITE_ROWS_EVENTv2 {
			return errors.New("expected timestamped instance insert")
		}
		for _, row := range data.Rows {
			id, ok := row[0].(int64)
			if !ok {
				return errors.New("invalid change_id in binlog")
			}
			log.pending = append(log.pending, id)
		}
	case *replication.XIDEvent:
		for _, id := range log.pending {
			if _, exists := log.commits[id]; exists {
				return fmt.Errorf("repeated instance insert %d", id)
			}
			log.commits[id] = log.at
		}
		log.pending = log.pending[:0]
		log.at = 0
	}
	return nil
}
