package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"asyncflow-dispatch-lab/internal/lab"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
)

type container struct {
	dir, image string
}

func inspect(ctx context.Context, service string) (container, error) {
	var c container
	id, err := exec.CommandContext(ctx, "scripts/compose", "ps", "-q", service).Output()
	if err != nil {
		return c, err
	}
	raw, err := exec.CommandContext(ctx, "docker", "inspect", "--format", "{{.State.Pid}} {{.Image}} {{.HostConfig.CpusetCpus}}", strings.TrimSpace(string(id))).Output()
	if err != nil {
		return c, err
	}
	fields := strings.Fields(string(raw))
	if len(fields) != 3 || fields[2] != os.Getenv("LAB_CPUS") {
		return c, fmt.Errorf("unexpected CPU binding for %s", service)
	}
	group, err := os.ReadFile("/proc/" + fields[0] + "/cgroup")
	if err != nil {
		return c, err
	}
	path, ok := strings.CutPrefix(strings.TrimSpace(string(group)), "0::/")
	if !ok || path == "" {
		return c, errors.New("expected dedicated cgroup v2")
	}
	c.dir = filepath.Join("/sys/fs/cgroup", path)
	c.image = fields[1]
	return c, nil
}

func counter(path, name string) (int64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	for line := range strings.Lines(string(data)) {
		f := strings.Fields(line)
		if name == "" && len(f) == 1 {
			return strconv.ParseInt(f[0], 10, 64)
		}
		if len(f) >= 2 && f[0] == name {
			return strconv.ParseInt(f[1], 10, 64)
		}
	}
	return 0, fmt.Errorf("counter %q unavailable", name)
}

func (c container) cpu() (int64, error) {
	return counter(filepath.Join(c.dir, "cpu.stat"), "usage_usec")
}

type sample struct {
	AtUS                int64
	MemoryBytes         map[string]int64
	SlotBytes, GroupLag *int64
}

type accounting struct {
	Images                                       map[string]string
	CPUUS                                        map[string]int64
	TotalCPUUS, DispatchCPUUS, PeakDispatchBytes int64
	Samples                                      []sample
}

type monitor struct {
	source     *sql.DB
	containers map[string]container
	kafka      *kgo.Client
	baseline   map[string]int64
}

func (m *monitor) prepare(ctx context.Context, source *sql.DB, cdc bool, a *accounting) error {
	m.source = source
	if _, err := source.ExecContext(ctx, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements"); err != nil {
		return err
	}
	services := []string{"postgres", "mysql"}
	if cdc {
		services = append(services, "kafka", "connect")
	}
	a.Images = make(map[string]string)
	m.containers = make(map[string]container)
	for _, name := range services {
		c, err := inspect(ctx, name)
		if err != nil {
			return fmt.Errorf("inspect %s: %w", name, err)
		}
		m.containers[name] = c
		a.Images[name] = c.image
	}
	if cdc {
		// The observer never joins the group. Use the single-group offset API.
		client, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:27402"), kgo.MaxVersions(kversion.V2_8_0()))
		if err != nil {
			return err
		}
		m.kafka = client
	}
	return nil
}

func (m *monitor) begin(ctx context.Context) error {
	if _, err := m.source.ExecContext(ctx, "SELECT pg_stat_statements_reset()"); err != nil {
		return err
	}
	m.baseline = make(map[string]int64)
	for name, c := range m.containers {
		v, err := c.cpu()
		if err != nil {
			return err
		}
		m.baseline[name] = v
	}
	return nil
}

func (m *monitor) finish(dispatchUS int64, a *accounting) error {
	a.CPUUS = map[string]int64{"dispatcher": dispatchUS}
	a.TotalCPUUS = dispatchUS
	for name, c := range m.containers {
		end, err := c.cpu()
		if err != nil {
			return err
		}
		diff := end - m.baseline[name]
		if diff < 0 {
			return fmt.Errorf("%s CPU counter decreased", name)
		}
		a.CPUUS[name] = diff
		a.TotalCPUUS += diff
	}
	a.DispatchCPUUS = dispatchUS + a.CPUUS["kafka"] + a.CPUUS["connect"]
	return nil
}

func (m *monitor) sample(ctx context.Context, pid int, a *accounting) error {
	ctx, cancel := context.WithTimeout(ctx, 4*second)
	defer cancel()
	s := sample{AtUS: time.Now().UnixMicro(), MemoryBytes: map[string]int64{"dispatcher": 0}}
	if pid != 0 {
		rss, err := counter(fmt.Sprintf("/proc/%d/status", pid), "VmRSS:")
		if err != nil {
			return err
		}
		s.MemoryBytes["dispatcher"] = rss * 1024
	}
	for name, c := range m.containers {
		bytes, err := counter(filepath.Join(c.dir, "memory.current"), "")
		if err != nil {
			return err
		}
		s.MemoryBytes[name] = bytes
	}
	a.PeakDispatchBytes = max(a.PeakDispatchBytes, s.MemoryBytes["dispatcher"]+s.MemoryBytes["kafka"]+s.MemoryBytes["connect"])
	if m.kafka != nil {
		var bytes int64
		err := m.source.QueryRowContext(ctx, `SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint
			FROM pg_replication_slots WHERE slot_name=$1`, lab.Slot).Scan(&bytes)
		if err != nil {
			return err
		}
		lag, err := groupLag(ctx, m.kafka)
		if err != nil {
			return fmt.Errorf("group lag: %w", err)
		}
		s.SlotBytes, s.GroupLag = &bytes, &lag
	}
	a.Samples = append(a.Samples, s)
	return nil
}

func groupLag(ctx context.Context, client *kgo.Client) (int64, error) {
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Group = lab.Group
	req.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: lab.Topic, Partitions: []int32{0}}}
	resp, err := req.RequestWith(ctx, client)
	if err != nil {
		return 0, err
	}
	if err = kerr.ErrorForCode(resp.ErrorCode); err != nil {
		return 0, err
	}
	if len(resp.Topics) != 1 || len(resp.Topics[0].Partitions) != 1 {
		return 0, errors.New("missing consumer offset")
	}
	committed := resp.Topics[0].Partitions[0]
	if err = kerr.ErrorForCode(committed.ErrorCode); err != nil {
		return 0, err
	}
	list := kmsg.NewPtrListOffsetsRequest()
	p := kmsg.NewListOffsetsRequestTopicPartition()
	p.Timestamp = -1
	list.Topics = []kmsg.ListOffsetsRequestTopic{{Topic: lab.Topic, Partitions: []kmsg.ListOffsetsRequestTopicPartition{p}}}
	ends, err := list.RequestWith(ctx, client)
	if err != nil {
		return 0, err
	}
	if len(ends.Topics) != 1 || len(ends.Topics[0].Partitions) != 1 {
		return 0, errors.New("missing end offset")
	}
	end := ends.Topics[0].Partitions[0]
	if err = kerr.ErrorForCode(end.ErrorCode); err != nil {
		return 0, err
	}
	lag := end.Offset - max(0, committed.Offset)
	if lag < 0 {
		return 0, errors.New("group offset beyond log end")
	}
	return lag, nil
}

type pgStats struct {
	Calls, PollCalls, PollRows, IndexEntries, SequentialTuples int64
}

func (s *pgStats) read(ctx context.Context, source *sql.DB) error {
	// Read before scanning either table for reconciliation. The poller has
	// disconnected, so its cumulative index stats are already flushed.
	return source.QueryRowContext(ctx, `
		WITH q AS (
			SELECT calls, rows, query LIKE 'SELECT change_id%FROM changes%WHERE%' AS poll
			FROM pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())
		)
		SELECT COALESCE(sum(calls),0)::bigint,
		       COALESCE(sum(calls) FILTER (WHERE poll),0)::bigint,
		       COALESCE(sum(rows) FILTER (WHERE poll),0)::bigint,
		       (SELECT sum(idx_tup_read)::bigint FROM pg_stat_user_indexes WHERE relname='changes'),
		       (SELECT seq_tup_read FROM pg_stat_user_tables WHERE relname='changes')
		FROM q`).Scan(&s.Calls, &s.PollCalls, &s.PollRows, &s.IndexEntries, &s.SequentialTuples)
}
