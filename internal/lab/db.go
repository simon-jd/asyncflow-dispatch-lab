// Package lab connects to one disposable dispatch experiment.
package lab

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"time"

	"github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
)

type Databases struct {
	Source *sql.DB
	Sink   *sql.DB
}

// Open waits for the two databases and installs the append-only tables.
func Open(ctx context.Context) (*Databases, error) {
	password := os.Getenv("LAB_PASSWORD")
	if password == "" {
		return nil, errors.New("run under scripts/with-stack")
	}
	pg := url.URL{
		Scheme: "postgres", User: url.UserPassword("lab", password),
		Host: "127.0.0.1:27400", Path: "/dispatch", RawQuery: "sslmode=disable",
	}
	source, err := sql.Open("pgx", pg.String())
	if err != nil {
		return nil, err
	}
	cfg := mysql.NewConfig()
	cfg.Net, cfg.Addr = "tcp", "127.0.0.1:27401"
	cfg.User, cfg.Passwd, cfg.DBName = "lab", password, "dispatch"
	sink, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		source.Close()
		return nil, err
	}
	db := &Databases{source, sink}
	if err := db.setup(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func (db *Databases) Close() {
	db.Source.Close()
	db.Sink.Close()
}

func (db *Databases) setup(ctx context.Context) error {
	if err := waitReady(ctx, db.Source); err != nil {
		return fmt.Errorf("postgres: %w", err)
	}
	if _, err := db.Source.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS changes (
		change_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
		writer_xid xid8 NOT NULL DEFAULT pg_current_xact_id()
	);
	CREATE INDEX IF NOT EXISTS changes_by_writer ON changes (writer_xid, change_id)`); err != nil {
		return err
	}
	if err := waitReady(ctx, db.Sink); err != nil {
		return fmt.Errorf("mysql: %w", err)
	}
	_, err := db.Sink.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS instances (
		change_id bigint PRIMARY KEY
	) ENGINE=InnoDB`)
	return err
}

func waitReady(ctx context.Context, db *sql.DB) error {
	for {
		err := db.PingContext(ctx)
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w (last ping: %v)", ctx.Err(), err)
		case <-time.After(time.Second):
		}
	}
}
