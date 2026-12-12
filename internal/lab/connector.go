package lab

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"time"
)

const (
	connectURL   = "http://127.0.0.1:27403/connectors"
	connectorURL = connectURL + "/dispatch"
	Slot         = "dispatch_slot"
)

// StartConnector must finish before the first source write. This is a fresh
// stack, with no history to snapshot. Keep credentials out of logs and files.
func (db *Databases) StartConnector(ctx context.Context) error {
	client := &http.Client{
		Timeout:       10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	defer client.CloseIdleConnections()
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, connectURL, nil)
		if err != nil {
			return err
		}
		resp, err := client.Do(req)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for Connect: %w", ctx.Err())
		case <-time.After(time.Second):
		}
	}

	config, err := json.Marshal(map[string]string{
		"connector.class":                "io.debezium.connector.postgresql.PostgresConnector",
		"plugin.name":                    "pgoutput",
		"database.hostname":              "postgres",
		"database.port":                  "5432",
		"database.user":                  "lab",
		"database.password":              os.Getenv("LAB_PASSWORD"),
		"database.dbname":                "dispatch",
		"slot.name":                      Slot,
		"publication.name":               "dispatch_publication",
		"publication.autocreate.mode":    "filtered",
		"table.include.list":             `public\.changes`,
		"column.include.list":            `public\.changes\.change_id`,
		"topic.prefix":                   "dispatch",
		"snapshot.mode":                  "no_data",
		"value.converter":                "org.apache.kafka.connect.json.JsonConverter",
		"value.converter.schemas.enable": "false",
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, connectorURL+"/config", bytes.NewReader(config))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return fmt.Errorf("configure connector: %s", resp.Status)
	}
	for {
		active, err := db.streaming(ctx, client)
		if err != nil || active {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for replication: %w", ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (db *Databases) streaming(ctx context.Context, client *http.Client) (bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, connectorURL+"/status", nil)
	if err != nil {
		return false, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return false, nil
	}
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("connector status: %s", resp.Status)
	}
	type state struct{ State string }
	var status struct {
		Connector state
		Tasks     []state
	}
	if err := json.NewDecoder(resp.Body).Decode(&status); err != nil {
		return false, err
	}
	if status.Connector.State == "FAILED" || (len(status.Tasks) > 0 && status.Tasks[0].State == "FAILED") {
		return false, errors.New("Debezium connector or task failed")
	}
	if status.Connector.State != "RUNNING" || len(status.Tasks) != 1 || status.Tasks[0].State != "RUNNING" {
		return false, nil
	}
	var active bool
	err = db.Source.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM pg_replication_slots s JOIN pg_stat_replication r ON r.pid = s.active_pid
		WHERE s.slot_name = $1 AND r.state = 'streaming'
	)`, Slot).Scan(&active)
	return active, err
}
