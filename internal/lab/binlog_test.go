package lab

import (
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"
)

func TestBatchCommit(t *testing.T) {
	const start = 1750000000123456
	const end = start + 250123
	log := commitLog{commits: make(map[int64]int64)}
	gtid := &replication.BinlogEvent{Event: &replication.GTIDEvent{ImmediateCommitTimestamp: end}}
	writes := &replication.BinlogEvent{
		Header: &replication.EventHeader{EventType: replication.WRITE_ROWS_EVENTv2},
		Event: &replication.RowsEvent{
			Table: &replication.TableMapEvent{Schema: []byte("dispatch"), Table: []byte("instances")},
			Rows:  [][]any{{int64(7)}, {int64(9)}},
		},
	}
	xid := &replication.BinlogEvent{Event: &replication.XIDEvent{}}
	for _, event := range []*replication.BinlogEvent{gtid, writes} {
		if err := log.accept(event); err != nil {
			t.Fatal(err)
		}
	}
	if len(log.commits) != 0 {
		t.Fatal("counted an uncommitted transaction")
	}
	if err := log.accept(xid); err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{7, 9} {
		o := Observation{id, start, log.commits[id]}
		if d, ok := o.Latency(); !ok || d != 250123*time.Microsecond {
			t.Fatalf("change %d: latency=%v dispatched=%v", id, d, ok)
		}
	}
	if _, ok := (Observation{8, start, log.commits[8]}).Latency(); ok {
		t.Fatal("missing change counted as dispatched")
	}
}
