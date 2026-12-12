package lab

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

// Use the same MySQL statement and batch ceiling on both dispatch paths.
const BatchSize = 512

func (db *Databases) dispatch(ctx context.Context, ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	query := "INSERT INTO instances (change_id) VALUES (?)" + strings.Repeat(",(?)", len(ids)-1) +
		" ON DUPLICATE KEY UPDATE change_id=change_id"
	_, err := db.Sink.ExecContext(ctx, query, args...)
	return err
}

type Watermark string

const (
	Naive Watermark = "naive"
	Safe  Watermark = "safe"
)

type cursor struct {
	id  int64
	xid string // full xid8 in decimal, empty on the ID-only path
}

func (c cursor) query() (string, []any) {
	if c.xid == "" {
		return "SELECT change_id FROM changes WHERE change_id > $1 ORDER BY change_id", []any{c.id}
	}
	// Below the statement snapshot's xmin, no transaction can still commit.
	// Pair the writer with the row ID to allow multiple changes per transaction.
	return `SELECT change_id, writer_xid::text AS writer FROM changes
		WHERE (writer_xid, change_id) > ($1::text::xid8, $2)
		  AND writer_xid < pg_snapshot_xmin(pg_current_snapshot())
		ORDER BY writer_xid, change_id`, []any{c.xid, c.id}
}

type Poller struct {
	db   *Databases
	conn *sql.Conn
	last cursor
}

func NewPoller(ctx context.Context, db *Databases, mode Watermark) (*Poller, error) {
	var start cursor
	switch mode {
	case Naive:
	case Safe:
		start.xid = "0"
	default:
		return nil, fmt.Errorf("unknown watermark %q", mode)
	}
	conn, err := db.Source.Conn(ctx)
	if err != nil {
		return nil, err
	}
	// Keep even a tiny table on the ordered index path.
	if _, err := conn.ExecContext(ctx, "SET enable_seqscan = off; SET enable_bitmapscan = off"); err != nil {
		conn.Close()
		return nil, err
	}
	return &Poller{db: db, conn: conn, last: start}, nil
}

func (p *Poller) Close() error {
	_, err := p.conn.ExecContext(context.Background(), "RESET enable_seqscan; RESET enable_bitmapscan")
	closeErr := p.conn.Close()
	if err != nil {
		return err
	}
	return closeErr
}

// Explain uses the same dedicated connection and parameters as Poll.
func (p *Poller) Explain(ctx context.Context) (string, error) {
	query, args := p.last.query()
	rows, err := p.conn.QueryContext(ctx, "EXPLAIN (COSTS OFF) "+query, args...)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			return "", err
		}
		lines = append(lines, line)
	}
	return strings.Join(lines, "\n"), rows.Err()
}

// Poll streams one statement snapshot. Advance only past successful batches.
func (p *Poller) Poll(ctx context.Context) (int, error) {
	query, args := p.last.query()
	rows, err := p.conn.QueryContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	ids := make([]int64, 0, BatchSize)
	var next cursor
	fields := []any{&next.id}
	if p.last.xid != "" {
		fields = append(fields, &next.xid)
	}
	n := 0
	flush := func() error {
		if err := p.db.dispatch(ctx, ids); err != nil {
			return err
		}
		p.last = next
		n += len(ids)
		ids = ids[:0]
		return nil
	}
	for rows.Next() {
		if err := rows.Scan(fields...); err != nil {
			return n, err
		}
		ids = append(ids, next.id)
		if len(ids) == BatchSize {
			if err := flush(); err != nil {
				return n, err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return n, err
	}
	if len(ids) != 0 {
		err = flush()
	}
	return n, err
}
