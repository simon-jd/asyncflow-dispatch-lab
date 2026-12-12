package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"

	"asyncflow-dispatch-lab/internal/lab"
)

type dispatcher struct {
	bin, strategy, watermark string
	hz, priorUS              int64
	cmd                      *exec.Cmd
	done                     chan error
}

func (d *dispatcher) start(ctx context.Context, resume bool) (string, error) {
	args := []string{"-strategy", d.strategy}
	if d.strategy != "E" {
		args = append(args, "-watermark", d.watermark)
	} else if resume {
		args = append(args, "-resume")
	}
	cmd := exec.Command(d.bin, args...)
	cmd.Stderr = os.Stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		return "", err
	}
	if err := cmd.Start(); err != nil {
		return "", err
	}
	d.cmd = cmd
	d.done = make(chan error, 1)
	ready := make(chan string, 1)
	go func(done chan error) {
		sc := bufio.NewScanner(out)
		var lines []string
		for sc.Scan() {
			if sc.Text() == "READY" {
				ready <- strings.Join(lines, "\n")
			} else {
				lines = append(lines, sc.Text())
			}
		}
		done <- errors.Join(sc.Err(), cmd.Wait())
	}(d.done)
	select {
	case plan := <-ready:
		if d.strategy != "E" && (!strings.Contains(plan, "Index") || !strings.Contains(plan, "Index Cond:")) {
			return plan, errors.New("poll plan is not an index range")
		}
		return plan, nil
	case err := <-d.done:
		d.cmd = nil
		return "", fmt.Errorf("dispatcher exited before READY (%v)", err)
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (d *dispatcher) pid() int {
	if d.cmd == nil {
		return 0
	}
	return d.cmd.Process.Pid
}

// Charge a stopped process through its final wait status. Subtract only
// the original startup CPU. A recovery pays for the entire second process.
func (d *dispatcher) stop() error {
	if d.cmd == nil {
		return nil
	}
	cmd := d.cmd
	d.cmd = nil
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		return err
	}
	select {
	case err := <-d.done:
		if err != nil {
			return err
		}
		s := cmd.ProcessState
		d.priorUS += (s.UserTime() + s.SystemTime()).Microseconds()
		return nil
	case <-time.After(10 * second):
		cmd.Process.Kill()
		<-d.done
		return errors.New("dispatcher shutdown timeout")
	}
}

func (d *dispatcher) cpu() (int64, error) {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", d.pid()))
	if err != nil {
		return 0, err
	}
	// The comm field can contain spaces. Field 3 starts after its last ')'.
	fields := strings.Fields(string(data[strings.LastIndexByte(string(data), ')')+1:]))
	if len(fields) < 13 {
		return 0, errors.New("missing process CPU fields")
	}
	user, err := strconv.ParseInt(fields[11], 10, 64)
	if err != nil {
		return 0, err
	}
	system, err := strconv.ParseInt(fields[12], 10, 64)
	if err != nil {
		return 0, err
	}
	return d.priorUS + (user+system)*1000000/d.hz, nil
}

const connectorURL = "http://127.0.0.1:27403/connectors/dispatch"

func switchConnector(ctx context.Context, source *sql.DB, resume bool) error {
	action, want := "stop", "STOPPED"
	if resume {
		action, want = "resume", "RUNNING"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, connectorURL+"/"+action, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("connector %s: %s", action, resp.Status)
	}
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, connectorURL+"/status", nil)
		if err != nil {
			return err
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		type state struct{ State string }
		var status struct {
			Connector state
			Tasks     []state
		}
		err = json.NewDecoder(resp.Body).Decode(&status)
		resp.Body.Close()
		if err != nil {
			return err
		}
		if status.Connector.State == "FAILED" || (len(status.Tasks) > 0 && status.Tasks[0].State == "FAILED") {
			return errors.New("connector failed during outage")
		}
		if status.Connector.State == want && (!resume || (len(status.Tasks) == 1 && status.Tasks[0].State == "RUNNING")) {
			var active bool
			if err := source.QueryRowContext(ctx, "SELECT active FROM pg_replication_slots WHERE slot_name=$1", lab.Slot).Scan(&active); err != nil {
				return err
			}
			if active == resume {
				return nil
			}
		}
		if err := waitUntil(ctx, time.Now().Add(200*time.Millisecond)); err != nil {
			return err
		}
	}
}

type fault struct {
	StopUS, DownUS, ResumeUS, ReadyUS int64
}

// The writer clock is independent of all control plane operations.
func (f *fault) toggle(ctx context.Context, load string, source *sql.DB, d *dispatcher, resume bool) error {
	ctx, cancel := context.WithTimeout(ctx, 30*second)
	defer cancel()
	if resume {
		f.ResumeUS = time.Now().UnixMicro()
	} else {
		f.StopUS = time.Now().UnixMicro()
	}
	var err error
	switch {
	case load == "connector":
		err = switchConnector(ctx, source, resume)
	case resume:
		_, err = d.start(ctx, true)
	default:
		err = d.stop()
	}
	if err != nil {
		return fmt.Errorf("fault transition: %w", err)
	}
	if resume {
		f.ReadyUS = time.Now().UnixMicro()
	} else {
		f.DownUS = time.Now().UnixMicro()
	}
	return nil
}
