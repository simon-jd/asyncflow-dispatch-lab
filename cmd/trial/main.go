// Command trial drives one isolated load and reconciles the committed rows.
// Invoke it via the matrix runner so each trial has a fresh Compose project.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"asyncflow-dispatch-lab/internal/lab"
)

type result struct {
	Load, Variant          string
	Round                  int
	Smoke                  bool
	CPUs, Kernel, Go, Plan string
	StartUS, EndUS         int64
	Fault                  fault
	Writes                 loadStats
	Resources              accounting
	Postgres               *pgStats
	Audit                  *dispatchStats
	Failure                string
}

func main() {
	var r result
	flag.StringVar(&r.Load, "load", "", "workload key")
	flag.StringVar(&r.Variant, "variant", "", "strategy with watermark or E")
	flag.IntVar(&r.Round, "round", 0, "1, 2 or 3")
	flag.BoolVar(&r.Smoke, "smoke", false, "short functional check only")
	bin := flag.String("dispatcher", "", "path to dispatcher")
	dest := flag.String("out", "", "trial output directory")
	flag.Parse()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	err := r.run(ctx, *bin, *dest)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		r.Failure = err.Error()
	}
	data, jsonErr := json.MarshalIndent(&r, "", "  ")
	if jsonErr == nil {
		jsonErr = os.WriteFile(filepath.Join(*dest, "trial.json"), append(data, '\n'), 0600)
	}
	if jsonErr != nil {
		fmt.Fprintln(os.Stderr, jsonErr)
		os.Exit(1)
	}
	if err != nil {
		os.Exit(1)
	}
}

func (r *result) run(ctx context.Context, bin, dest string) error {
	strategy, mode, _ := strings.Cut(r.Variant, ".")
	w, err := profile(r.Load, strategy, r.Smoke)
	if err != nil {
		return err
	}
	if r.Round < 1 || r.Round > 3 {
		return errors.New("invalid round")
	}
	setup, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	r.CPUs = os.Getenv("LAB_CPUS")
	r.Go = runtime.Version()
	kernel, err := os.ReadFile("/proc/sys/kernel/osrelease")
	if err != nil {
		return err
	}
	r.Kernel = strings.TrimSpace(string(kernel))
	hz, err := exec.CommandContext(setup, "getconf", "CLK_TCK").Output()
	if err != nil {
		return err
	}
	d := dispatcher{bin: bin, strategy: strategy, watermark: mode}
	d.hz, err = strconv.ParseInt(strings.TrimSpace(string(hz)), 10, 64)
	if err != nil || d.hz <= 0 {
		return errors.New("invalid CLK_TCK")
	}

	db, err := lab.Open(setup)
	if err != nil {
		return err
	}
	defer db.Close()
	var pool writers
	defer pool.close()
	if err := pool.prepare(setup, db.Source); err != nil {
		return err
	}
	stream := w.arrivals(r.Round)
	var m monitor
	if err := m.prepare(setup, db.Source, strategy == "E", &r.Resources); err != nil {
		return err
	}
	if m.kafka != nil {
		defer m.kafka.Close()
	}
	defer d.stop()
	r.Plan, err = d.start(setup, false)
	if err != nil {
		return err
	}
	if err := waitUntil(setup, time.Now().Add(w.warm)); err != nil {
		return err
	}
	if err := m.begin(setup); err != nil {
		return err
	}
	before, err := d.cpu()
	if err != nil {
		return err
	}

	start := time.Now()
	r.StartUS = start.UnixMicro()
	writeCtx, stopWrites := context.WithCancel(ctx)
	defer stopWrites()
	finished := make(chan error, 1)
	go func() {
		stats, err := pool.generate(writeCtx, start, w, stream)
		r.Writes = stats
		finished <- err
	}()
	err = r.watch(ctx, start, w, &m, &d)
	r.EndUS = time.Now().UnixMicro()
	after, readErr := d.cpu()
	var costErr error
	if readErr == nil {
		costErr = m.finish(after-before, &r.Resources)
	}
	stopErr := d.stop()
	stopWrites()
	writeErr := <-finished
	runErr := errors.Join(err, readErr, costErr, stopErr, writeErr)
	if stopErr != nil {
		return runErr
	}

	audit, cancelAudit := context.WithTimeout(ctx, time.Minute)
	defer cancelAudit()
	var pg pgStats
	if err := pg.read(audit, db.Source); err != nil {
		runErr = errors.Join(runErr, err)
	} else {
		r.Postgres = &pg
		if (strategy == "E") != (pg.PollCalls == 0) {
			runErr = errors.Join(runErr, errors.New("poll counter inconsistent with strategy"))
		}
	}
	rows, err := db.Observe(audit, filepath.Join(os.Getenv("LAB_DIR"), "mysql"))
	if err != nil {
		return errors.Join(runErr, err)
	}
	stats := summarize(rows, r.Fault.ResumeUS, r.Resources.TotalCPUUS)
	if readErr != nil || costErr != nil {
		stats.CPUSecondsPer1000 = nil
	}
	r.Audit = &stats
	if len(rows) != len(stream) {
		runErr = errors.Join(runErr, errors.New("source count differs from offered load"))
	}
	if w.downtime != 0 && (r.Fault.ReadyUS == 0 || stats.PreResume == 0 || stats.PreResume == len(rows)) {
		runErr = errors.Join(runErr, errors.New("incomplete interruption or no writes on both sides of restart"))
	}
	return errors.Join(runErr, writeRows(filepath.Join(dest, "rows.csv.gz"), rows))
}

// Fault transitions are serialized with sampling. Take an extra observation
// immediately before restart so the accumulated backlog is visible.
func (r *result) watch(ctx context.Context, start time.Time, w workload, m *monitor, d *dispatcher) error {
	end := start.Add(w.horizon + w.drain)
	next := start
	var action time.Time
	if w.downtime > 0 {
		action = start.Add(w.outageAt)
	}
	for {
		wake := next
		if !action.IsZero() && action.Before(wake) {
			wake = action
		}
		if wake.After(end) {
			wake = end
		}
		if err := waitUntil(ctx, wake); err != nil {
			return err
		}
		now := time.Now()
		if !now.Before(end) {
			return nil
		}
		transition := !action.IsZero() && !now.Before(action)
		resume := r.Fault.DownUS != 0
		if !now.Before(next) || (transition && resume) {
			if err := m.sample(ctx, d.pid(), &r.Resources); err != nil {
				return err
			}
			for !next.After(now) {
				next = next.Add(w.period)
			}
		}
		if transition {
			if err := r.Fault.toggle(ctx, r.Load, m.source, d, resume); err != nil {
				return err
			}
			if resume {
				action = time.Time{}
			} else {
				action = time.Now().Add(w.downtime)
			}
		}
	}
}
