package reconcile_test

import (
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/reconcile"
)

const downInterval = 10 * time.Second

func TestServiceDownGap(t *testing.T) {
	last := periodsT0
	for _, tc := range []struct {
		name string
		gap  time.Duration
		want bool
	}{
		{"2.9 intervals", 29 * time.Second, false},
		{"3 intervals", 30 * time.Second, false},
		{"3.1 intervals", 31 * time.Second, true},
	} {
		now := last.Add(tc.gap)
		p, ok := reconcile.ServiceDownPeriod(last, now, downInterval, false)
		if ok != tc.want {
			t.Fatalf("%s: ok = %v, want %v", tc.name, ok, tc.want)
		}
		if !ok {
			continue
		}
		if p.Kind != reconcile.PeriodServiceNotRunning || p.Scope != (reconcile.Object{}) ||
			!p.Start.Equal(last) || p.End == nil || !p.End.Equal(now) {
			t.Errorf("%s: period = %+v", tc.name, p)
		}
	}
}

func TestServiceDownAtStartup(t *testing.T) {
	for _, gap := range []time.Duration{time.Nanosecond, time.Second, 5 * downInterval} {
		p, ok := reconcile.ServiceDownPeriod(periodsT0, periodsT0.Add(gap), downInterval, true)
		if !ok || !p.Start.Equal(periodsT0) || p.End == nil || !p.End.Equal(periodsT0.Add(gap)) {
			t.Errorf("gap %v: got %+v, %v", gap, p, ok)
		}
	}
	if _, ok := reconcile.ServiceDownPeriod(periodsT0, periodsT0, downInterval, true); ok {
		t.Error("equal instants gave a period")
	}
}

func TestServiceDownWithoutRecord(t *testing.T) {
	for _, startup := range []bool{false, true} {
		if p, ok := reconcile.ServiceDownPeriod(time.Time{}, periodsT0, downInterval, startup); ok {
			t.Errorf("startup=%v: got %+v", startup, p)
		}
	}
}

func TestServiceDownClockBackwards(t *testing.T) {
	for _, startup := range []bool{false, true} {
		if p, ok := reconcile.ServiceDownPeriod(periodsT0, periodsT0.Add(-time.Hour), downInterval, startup); ok {
			t.Errorf("startup=%v: got %+v", startup, p)
		}
	}
}

func TestServiceDownStripsMonotonic(t *testing.T) {
	now := time.Now()
	if now.String() == now.Round(0).String() {
		t.Skip("time.Now has no monotonic reading on this platform")
	}
	last := now.Add(-time.Hour)
	p, ok := reconcile.ServiceDownPeriod(last, now, downInterval, false)
	if !ok || p.End == nil {
		t.Fatalf("got %+v, %v", p, ok)
	}
	if p.Start.String() != p.Start.Round(0).String() || p.End.String() != p.End.Round(0).String() {
		t.Errorf("monotonic reading kept: %v to %v", p.Start, p.End)
	}
}

func TestServiceDownPeriodOfSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name    string
		last    time.Time
		gap     time.Duration
		startup bool
	}{
		{"short gap while running", periodsT0, 2 * downInterval, false},
		{"long gap while running", periodsT0, 5 * downInterval, false},
		{"gap at startup", periodsT0, time.Second, true},
		{"no alive instant while running", time.Time{}, 5 * downInterval, false},
		{"no alive instant at startup", time.Time{}, 5 * downInterval, true},
	} {
		s := reconcile.Snapshot{LastAlive: tc.last, Now: periodsT0.Add(tc.gap), Interval: downInterval}
		got, gotOK := reconcile.ServiceDownPeriodOf(s, tc.startup)
		want, wantOK := reconcile.ServiceDownPeriod(tc.last, s.Now, downInterval, tc.startup)
		if gotOK != wantOK {
			t.Fatalf("%s: ok = %v, want %v", tc.name, gotOK, wantOK)
		}
		if got.Kind != want.Kind || !got.Start.Equal(want.Start) || (got.End == nil) != (want.End == nil) ||
			(got.End != nil && !got.End.Equal(*want.End)) {
			t.Errorf("%s: period = %+v, want %+v", tc.name, got, want)
		}
	}
}
