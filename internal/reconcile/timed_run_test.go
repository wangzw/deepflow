package reconcile_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/reconciletest"
)

var timedRunBase = time.Date(2026, 3, 2, 10, 0, 0, 0, time.UTC)

func timedRunAt(h, m int) time.Time {
	return time.Date(2026, 3, 2, h, m, 0, 0, time.UTC)
}

func timedRunLimits(silent, grace time.Duration) reconcile.Limits {
	return reconcile.Limits{Resolved: reconcile.ResolvedLimits{SilentFor: silent, StopGrace: grace}}
}

func timedRunKey(t *testing.T, build func(ids.RunID) (reconcile.CauseKey, error), run ids.RunID) reconcile.CauseKey {
	t.Helper()
	k, err := build(run)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func timedRunDown(from, to time.Time, kind reconcile.PeriodKind) reconcile.Period {
	return reconcile.Period{Kind: kind, Start: from, End: &to}
}

func TestJudgeRunSilent(t *testing.T) {
	half := 30 * time.Minute
	tp := func(v time.Time) *time.Time { return &v }
	silentKey := timedRunKey(t, reconcile.RunSilentKey, "run-1")

	tests := []struct {
		name    string
		now     time.Time
		run     reconcile.RunFact
		periods []reconcile.Period
		stalls  []reconcile.StallFact
		propose int
		clear   int
	}{
		{
			name: "from the start, under the limit", now: timedRunAt(10, 30),
			run: reconcile.RunFact{ID: "run-1", Project: "p", StartedAt: timedRunBase},
		},
		{
			name: "from the start, over the limit", now: timedRunAt(10, 31),
			run: reconcile.RunFact{ID: "run-1", Project: "p", StartedAt: timedRunBase}, propose: 1,
		},
		{
			name: "from the last output, not the start", now: timedRunAt(10, 40),
			run: reconcile.RunFact{ID: "run-1", Project: "p", StartedAt: timedRunBase, LastOutputAt: tp(timedRunAt(10, 20))},
		},
		{
			name: "restart after a backend period", now: timedRunAt(11, 20),
			run: reconcile.RunFact{ID: "run-1", Project: "p", StartedAt: timedRunBase},
			periods: []reconcile.Period{
				timedRunDown(timedRunAt(10, 20), timedRunAt(11, 0), reconcile.PeriodSandboxBackendUnreachable),
			},
		},
		{
			name: "over after a backend period", now: timedRunAt(11, 31),
			run: reconcile.RunFact{ID: "run-1", Project: "p", StartedAt: timedRunBase},
			periods: []reconcile.Period{
				timedRunDown(timedRunAt(10, 20), timedRunAt(11, 0), reconcile.PeriodSandboxBackendUnreachable),
			},
			propose: 1,
		},
		{
			name: "a kind that is not excluded counts", now: timedRunAt(10, 31),
			run: reconcile.RunFact{ID: "run-1", Project: "p", StartedAt: timedRunBase},
			periods: []reconcile.Period{
				timedRunDown(timedRunAt(10, 5), timedRunAt(10, 10), reconcile.PeriodProjectPaused),
			},
			propose: 1,
		},
		{
			name: "a run told to stop is still judged silent", now: timedRunAt(10, 31),
			run: reconcile.RunFact{ID: "run-1", Project: "p", StartedAt: timedRunBase, StopSentAt: tp(timedRunAt(10, 30))}, propose: 1,
		},
		{
			name: "default limit for the global assistant session", now: timedRunAt(10, 31),
			run: reconcile.RunFact{ID: "run-1", StartedAt: timedRunBase}, propose: 1,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := reconciletest.NewSnapshot(tc.now,
				reconciletest.WithLimits("", timedRunLimits(half, time.Hour)),
				reconciletest.WithLimits("p", timedRunLimits(half, time.Hour)),
				reconciletest.WithRun(tc.run))
			if tc.run.Project == "" {
				// Only the default is resolved: a project limit must not be read.
				s.Limits.Projects = nil
			}
			res, err := reconcile.TimedJudgeRuns(s, reconciletest.NewFakeElapsed(tc.now, tc.periods...))
			if err != nil {
				t.Fatal(err)
			}
			if len(res.Propose) != tc.propose || len(res.Clear) != tc.clear {
				t.Fatalf("propose %d clear %d, want %d and %d: %+v", len(res.Propose), len(res.Clear), tc.propose, tc.clear, res)
			}
			if len(res.Found)+len(res.Candidates) != 0 {
				t.Fatalf("runs must not produce anomalies: %+v", res)
			}
			for _, p := range res.Propose {
				if p.Situation != reconcile.SituationNoOutput || p.Key != silentKey && tc.run.StopSentAt == nil || p.Run != "run-1" {
					t.Fatalf("proposal %+v", p)
				}
			}
		})
	}

	t.Run("the walkthrough", func(t *testing.T) {
		out := timedRunAt(10, 0)
		run := reconcile.RunFact{ID: "run-1", Project: "p", StartedAt: timedRunBase.Add(-time.Hour), LastOutputAt: &out}
		down := timedRunDown(timedRunAt(10, 20), timedRunAt(12, 0), reconcile.PeriodServiceNotRunning)
		judge := func(now time.Time, extra ...reconciletest.SnapshotOption) reconcile.TimedResult {
			opts := append([]reconciletest.SnapshotOption{
				reconciletest.WithLimits("p", timedRunLimits(half, time.Hour)), reconciletest.WithRun(run),
			}, extra...)
			res, err := reconcile.TimedJudgeRuns(reconciletest.NewSnapshot(now, opts...), reconciletest.NewFakeElapsed(now, down))
			if err != nil {
				t.Fatal(err)
			}
			return res
		}
		// The service was down from 10:20 to 12:00; the silence restarts at 12:00.
		if r := judge(timedRunAt(10, 20)); len(r.Propose) != 0 {
			t.Fatalf("10:20: %+v", r)
		}
		if r := judge(timedRunAt(12, 20)); len(r.Propose) != 0 {
			t.Fatalf("12:20: %+v", r)
		}
		r := judge(timedRunAt(12, 31))
		if len(r.Propose) != 1 || !r.Propose[0].Since.Equal(timedRunAt(12, 0)) {
			t.Fatalf("12:31: %+v", r)
		}
		record := reconciletest.WithStall(reconcile.StallFact{Key: silentKey, Since: timedRunAt(12, 31)})
		if r := judge(timedRunAt(12, 32), record); len(r.Propose) != 0 || len(r.Clear) != 0 {
			t.Fatalf("12:32: %+v", r)
		}
		run.LastOutputAt = func() *time.Time { v := timedRunAt(12, 50); return &v }()
		if r := judge(timedRunAt(12, 51), record); len(r.Propose) != 0 || len(r.Clear) != 1 || r.Clear[0].Key != silentKey {
			t.Fatalf("12:51: %+v", r)
		}
	})

	t.Run("an unresolved limit is an error and the result is empty", func(t *testing.T) {
		now := timedRunAt(11, 0)
		s := reconciletest.NewSnapshot(now, reconciletest.WithRun(reconcile.RunFact{ID: "run-1", Project: "p", StartedAt: timedRunBase}))
		res, err := reconcile.TimedJudgeRuns(s, reconciletest.NewFakeElapsed(now))
		if err == nil || !strings.Contains(err.Error(), "SilentFor") {
			t.Fatalf("err = %v", err)
		}
		if len(res.Propose)+len(res.Clear) != 0 {
			t.Fatalf("result not empty: %+v", res)
		}
	})

	t.Run("a malformed run id is an error", func(t *testing.T) {
		now := timedRunAt(11, 0)
		s := reconciletest.NewSnapshot(now,
			reconciletest.WithLimits("", timedRunLimits(half, time.Hour)),
			reconciletest.WithRun(reconcile.RunFact{ID: "", StartedAt: timedRunBase}))
		if _, err := reconcile.TimedJudgeRuns(s, reconciletest.NewFakeElapsed(now)); err == nil {
			t.Fatal("no error")
		}
	})
}

func TestJudgeRunNotStopping(t *testing.T) {
	grace := 10 * time.Minute
	stop := timedRunAt(10, 0)
	run := reconcile.RunFact{
		ID: "run-1", Project: "p", StartedAt: timedRunBase.Add(-time.Hour),
		LastOutputAt: func() *time.Time { v := timedRunAt(10, 0); return &v }(), StopSentAt: &stop,
	}
	notStopping := timedRunKey(t, reconcile.RunNotStoppingKey, "run-1")

	judge := func(now time.Time, periods ...reconcile.Period) reconcile.TimedResult {
		s := reconciletest.NewSnapshot(now,
			reconciletest.WithLimits("p", timedRunLimits(10*time.Hour, grace)), reconciletest.WithRun(run))
		res, err := reconcile.TimedJudgeRuns(s, reconciletest.NewFakeElapsed(now, periods...))
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	if r := judge(timedRunAt(10, 10)); len(r.Propose) != 0 {
		t.Fatalf("at the grace: %+v", r)
	}
	r := judge(timedRunAt(10, 11))
	if len(r.Propose) != 1 || r.Propose[0].Situation != reconcile.SituationNotStopping ||
		r.Propose[0].Key != notStopping || !r.Propose[0].Since.Equal(stop) {
		t.Fatalf("over the grace: %+v", r)
	}
	for _, kind := range []reconcile.PeriodKind{reconcile.PeriodServiceNotRunning, reconcile.PeriodSandboxBackendUnreachable} {
		if r := judge(timedRunAt(10, 11), timedRunDown(timedRunAt(10, 2), timedRunAt(10, 8), kind)); len(r.Propose) != 0 {
			t.Fatalf("%v is not subtracted: %+v", kind, r)
		}
	}
	if r := judge(timedRunAt(10, 11), timedRunDown(timedRunAt(10, 2), timedRunAt(10, 8), reconcile.PeriodProjectPaused)); len(r.Propose) != 1 {
		t.Fatalf("a pause must not be subtracted: %+v", r)
	}

	t.Run("a run never told to stop is not judged", func(t *testing.T) {
		plain := run
		plain.StopSentAt = nil
		now := timedRunAt(10, 20)
		s := reconciletest.NewSnapshot(now, reconciletest.WithLimits("p", timedRunLimits(10*time.Hour, 0)), reconciletest.WithRun(plain))
		res, err := reconcile.TimedJudgeRuns(s, reconciletest.NewFakeElapsed(now))
		if err != nil || len(res.Propose) != 0 {
			t.Fatalf("%+v, %v", res, err)
		}
	})

	t.Run("a zero grace is an error", func(t *testing.T) {
		now := timedRunAt(10, 20)
		s := reconciletest.NewSnapshot(now, reconciletest.WithLimits("p", timedRunLimits(time.Hour, 0)), reconciletest.WithRun(run))
		if _, err := reconcile.TimedJudgeRuns(s, reconciletest.NewFakeElapsed(now)); err == nil || !strings.Contains(err.Error(), "StopGrace") {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestRunStallProposeAndClear(t *testing.T) {
	now := timedRunAt(12, 0)
	start := timedRunAt(9, 0)
	silent := timedRunKey(t, reconcile.RunSilentKey, "run-1")
	notStop := timedRunKey(t, reconcile.RunNotStoppingKey, "run-1")
	gone := timedRunKey(t, reconcile.RunSilentKey, "run-gone")
	fresh := timedRunAt(11, 55)

	over := reconcile.RunFact{ID: "run-1", Project: "p", StartedAt: start}
	under := reconcile.RunFact{ID: "run-1", Project: "p", StartedAt: start, LastOutputAt: &fresh}
	limits := reconciletest.WithLimits("p", timedRunLimits(time.Hour, time.Hour))
	// flow wrote the record of the silence of run-1 at 10:01.
	silentRecord := reconcile.StallFact{Key: silent, Since: timedRunAt(10, 1)}

	judgeAt := func(at time.Time, run reconcile.RunFact, periods []reconcile.Period, stalls ...reconcile.StallFact) (reconcile.TimedResult, error) {
		s := reconciletest.NewSnapshot(at, limits, reconciletest.WithRun(run))
		for _, st := range stalls {
			reconciletest.WithStall(st)(&s)
		}
		return reconcile.TimedJudgeRuns(s, reconciletest.NewFakeElapsed(at, periods...))
	}
	judge := func(run reconcile.RunFact, stalls ...reconcile.StallFact) reconcile.TimedResult {
		res, err := judgeAt(now, run, nil, stalls...)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}

	if r := judge(over); len(r.Propose) != 1 || len(r.Clear) != 0 {
		t.Fatalf("no record: %+v", r)
	}
	if r := judge(over, silentRecord); len(r.Propose) != 0 || len(r.Clear) != 0 {
		t.Fatalf("record and over: %+v", r)
	}
	if r := judge(under, silentRecord); len(r.Propose) != 0 || len(r.Clear) != 1 || r.Clear[0].Situation != reconcile.SituationNoOutput {
		t.Fatalf("record and not over: %+v", r)
	}
	if r := judge(under, reconcile.StallFact{Key: gone}); len(r.Propose) != 0 || len(r.Clear) != 0 {
		t.Fatalf("a record of a run no longer in progress gives nothing: %+v", r)
	}
	if r := judge(under, reconcile.StallFact{Key: notStop}); len(r.Propose) != 0 || len(r.Clear) != 0 {
		t.Fatalf("a not-stopping record of a run never told to stop is left alone: %+v", r)
	}

	t.Run("both situations are judged apart", func(t *testing.T) {
		stop := timedRunAt(10, 0)
		both := over
		both.StopSentAt = &stop
		r := judge(both, silentRecord)
		if len(r.Propose) != 1 || r.Propose[0].Situation != reconcile.SituationNotStopping || len(r.Clear) != 0 {
			t.Fatalf("%+v", r)
		}
	})

	t.Run("a restart of the count without new output keeps the record", func(t *testing.T) {
		at := timedRunAt(12, 10)
		for _, kind := range []reconcile.PeriodKind{reconcile.PeriodServiceNotRunning, reconcile.PeriodSandboxBackendUnreachable} {
			// The silence restarts at 12:00 and is not over at 12:10, but the
			// run has had no output since flow wrote the record.
			down := []reconcile.Period{timedRunDown(timedRunAt(11, 20), timedRunAt(12, 0), kind)}
			r, err := judgeAt(at, over, down, silentRecord)
			if err != nil || len(r.Propose) != 0 || len(r.Clear) != 0 {
				t.Fatalf("%v: %+v, %v; want neither a proposal nor a clear", kind, r, err)
			}

			out := timedRunAt(12, 5)
			spoke := over
			spoke.LastOutputAt = &out
			r, err = judgeAt(at, spoke, down, silentRecord)
			if err != nil || len(r.Propose) != 0 || len(r.Clear) != 1 || r.Clear[0].Key != silent {
				t.Fatalf("%v with output at 12:05: %+v, %v; want the record cleared", kind, r, err)
			}
		}
	})

	t.Run("a silent record without its time is a bad fact", func(t *testing.T) {
		r, err := judgeAt(now, under, nil, reconcile.StallFact{Key: silent})
		if !errors.Is(err, reconcile.ErrInvalidCauseKey) || !strings.Contains(err.Error(), string(silent)) ||
			!strings.Contains(err.Error(), "Since") {
			t.Fatalf("err = %v, want an ErrInvalidCauseKey error naming the record and its Since", err)
		}
		if len(r.Propose)+len(r.Clear) != 0 {
			t.Fatalf("result with an error = %+v, want empty", r)
		}
	})
}
