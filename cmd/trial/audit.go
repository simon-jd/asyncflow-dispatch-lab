package main

import (
	"bufio"
	"compress/gzip"
	"errors"
	"fmt"
	"os"
	"slices"

	"asyncflow-dispatch-lab/internal/lab"
)

type dispatchStats struct {
	Source, Delivered, Missing, Late1s, Late5s int
	P50US, P99US                               *int64
	PreResume, MissingAtCatchup                int
	CatchupUS                                  *int64
	CPUSecondsPer1000                          *float64
}

func rank(sorted []int64, percentile int) int64 {
	return sorted[(len(sorted)*percentile+99)/100-1]
}

func summarize(obs []lab.Observation, resume int64, cpuUS int64) dispatchStats {
	s := dispatchStats{Source: len(obs)}
	d := make([]int64, 0, len(obs))
	var catchup int64
	for _, o := range obs {
		if resume != 0 && o.SourceUS <= resume {
			s.PreResume++
			if o.InstanceUS == 0 {
				s.MissingAtCatchup++
			}
			catchup = max(catchup, o.InstanceUS-resume)
		}
		if o.InstanceUS == 0 {
			s.Missing++
			continue
		}
		us := o.InstanceUS - o.SourceUS
		if us > 1000000 {
			s.Late1s++
		}
		if us > 5000000 {
			s.Late5s++
		}
		d = append(d, us)
	}
	if s.PreResume > 0 && s.MissingAtCatchup == 0 {
		s.CatchupUS = &catchup
	}
	s.Delivered = len(d)
	if s.Delivered > 0 {
		slices.Sort(d)
		p50, p99 := rank(d, 50), rank(d, 99)
		s.P50US, s.P99US = &p50, &p99
		cost := float64(cpuUS) / 1000 / float64(s.Delivered)
		s.CPUSecondsPer1000 = &cost
	}
	return s
}

func writeRows(path string, rows []lab.Observation) error {
	out, err := os.Create(path)
	if err != nil {
		return err
	}
	z := gzip.NewWriter(out)
	buf := bufio.NewWriter(z)
	fmt.Fprintln(buf, "change_id,source_us,instance_us")
	for _, o := range rows {
		fmt.Fprintf(buf, "%d,%d,", o.ChangeID, o.SourceUS)
		if o.InstanceUS != 0 {
			fmt.Fprint(buf, o.InstanceUS)
		}
		fmt.Fprintln(buf)
	}
	return errors.Join(buf.Flush(), z.Close(), out.Close())
}
