package main

import (
	"testing"
	"time"

	"asyncflow-dispatch-lab/internal/lab"
)

func TestOfferedLoads(t *testing.T) {
	for _, tc := range []struct {
		load, strategy string
		count          int
	}{
		{"idle", "B", 30}, {"r1", "A", 900}, {"r100", "A", 90000}, {"r1", "D", 300},
		{"r10", "B", 3000}, {"r100", "C", 30000}, {"r1000", "E", 300000},
		{"burst", "C", 150000}, {"consumer", "D", 30000}, {"connector", "E", 78000}, {"reorder", "B", 30000},
	} {
		w, err := profile(tc.load, tc.strategy, false)
		if err != nil {
			t.Fatal(err)
		}
		a := w.arrivals(1)
		if len(a) != tc.count || a[len(a)-1].at >= w.horizon {
			t.Fatalf("%s: %d arrivals", tc.load, len(a))
		}
		for i, x := range a {
			begin := w.start + time.Duration(i)*w.interval
			if x.at < begin || x.at >= begin+w.interval {
				t.Fatalf("%s arrival %d outside stratum", tc.load, i)
			}
			if tc.load == "burst" && (x.at < 60*second || x.at >= 90*second) {
				t.Fatal("burst outside window")
			}
			var want time.Duration
			if tc.load == "reorder" && i%10 == 9 {
				want = time.Duration(1+i/10%5) * second
			}
			if x.hold != want {
				t.Fatalf("hold %s want %s", x.hold, want)
			}
		}
	}
}

func TestPairingAndFaults(t *testing.T) {
	short, _ := profile("r1", "B", false)
	long, _ := profile("r1", "A", false)
	a, b, c := short.arrivals(1), long.arrivals(1), short.arrivals(2)
	for i := range a {
		if a[i].at != b[i].at || a[i].at == c[i].at {
			t.Fatalf("bad pairing at %d", i)
		}
	}
	for _, load := range []string{"consumer", "connector"} {
		w, err := profile(load, "E", false)
		want := 60 * second
		if load == "connector" {
			want = 600 * second
		}
		if err != nil || w.outageAt != 60*second || w.downtime != want || w.outageAt+want >= w.horizon {
			t.Fatalf("%s: %+v %v", load, w, err)
		}
	}
}

func TestAudit(t *testing.T) {
	rows := []lab.Observation{
		{ChangeID: 1, SourceUS: 1, InstanceUS: 1000001},
		{ChangeID: 2, SourceUS: 2, InstanceUS: 5000002},
		{ChangeID: 3, SourceUS: 4, InstanceUS: 5000005},
		{ChangeID: 4, SourceUS: 5},
	}
	s := summarize(rows, 3, 9000000)
	if s.Delivered != 3 || s.Missing != 1 || s.Late1s != 2 || s.Late5s != 1 || *s.P50US != 5000000 || *s.P99US != 5000001 || *s.CPUSecondsPer1000 != 3000 || *s.CatchupUS != 4999999 || s.PreResume != 2 {
		t.Fatalf("bad summary: %+v", s)
	}
	s = summarize(rows, 5, 0)
	if s.MissingAtCatchup != 1 || s.CatchupUS != nil {
		t.Fatal("uncensored missing change")
	}
	s = summarize(rows[3:], 5, 42)
	if s.P50US != nil || s.P99US != nil || s.CPUSecondsPer1000 != nil {
		t.Fatal("empty results must be undefined")
	}
	values := make([]int64, 100)
	for i := range values {
		values[i] = int64(i + 1)
	}
	if rank(values, 99) != 99 || rank(values, 50) != 50 {
		t.Fatal("nearest rank at exact boundary")
	}
}
