package reconcile

import (
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func timedPlatformAt(h, m int) time.Time { return time.Date(2026, 3, 2, h, m, 0, 0, time.UTC) }

func timedPlatformSnapshot(limit time.Duration, projects ...ExternalProjectFact) Snapshot {
	return Snapshot{
		Now:      timedPlatformAt(11, 0),
		Limits:   LimitSet{Default: Limits{Resolved: ResolvedLimits{PlatformUnreadable: limit}}},
		External: ExternalFacts{Projects: projects},
	}
}

func timedPlatformFact(project ids.ProjectID, failure PlatformFailure, lastSuccess *time.Time) ExternalProjectFact {
	return ExternalProjectFact{Project: project, LastSuccessAt: lastSuccess, Failure: failure}
}

func timedPlatformTime(h, m int) *time.Time {
	t := timedPlatformAt(h, m)
	return &t
}

func timedPlatformPeriod(kind PeriodKind, project ids.ProjectID, start time.Time, end *time.Time) Period {
	return Period{Kind: kind, Scope: Object{Project: project, Kind: ObjectProject}, Start: start, End: end}
}

func timedPlatformRun(t *testing.T, s Snapshot) TimedResult {
	t.Helper()
	res, err := timedJudgePlatform(s, NewElapsed(s.Now, s.Periods))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Candidates)+len(res.Propose)+len(res.Clear) != 0 {
		t.Errorf("platform row gave more than Found: %+v", res)
	}
	return res
}

// timedPlatformWant checks that res found exactly the keys of the projects,
// in order, each waiting since the matching time.
func timedPlatformWant(t *testing.T, res TimedResult, keys []CauseKey, projects []ids.ProjectID, since []time.Time) {
	t.Helper()
	if len(res.Found) != len(keys) {
		t.Fatalf("Found = %+v, want keys %v", res.Found, keys)
	}
	for i, k := range keys {
		got := res.Found[i]
		want := Affected{Object: Object{Project: projects[i], Kind: ObjectProject}, Since: since[i]}
		if got.Key != k || !got.Since.Equal(since[i]) || got.Source != SourceReconcile || got.StopsDispatch ||
			len(got.Affected) != 1 || got.Affected[0].Object != want.Object || !got.Affected[0].Since.Equal(want.Since) {
			t.Errorf("Found[%d] = %+v, want key %s on %+v", i, got, k, want)
		}
	}
}

// TestJudgePlatform checks which projects with a failing platform
// observation are found, from when, and which time is not counted.
func TestJudgePlatform(t *testing.T) {
	t.Run("unreadable and rate-limited projects over the limit are found", func(t *testing.T) {
		s := timedPlatformSnapshot(30*time.Minute,
			timedPlatformFact("p1", PlatformUnreadable, timedPlatformTime(10, 0)),
			timedPlatformFact("p2", PlatformRateLimit, timedPlatformTime(10, 10)),
		)
		timedPlatformWant(t, timedPlatformRun(t, s),
			[]CauseKey{CausePlatformUnreadable, CausePlatformRateLimit},
			[]ids.ProjectID{"p1", "p2"},
			[]time.Time{timedPlatformAt(10, 0), timedPlatformAt(10, 10)})
	})

	t.Run("two unreadable projects give two anomalies with the same key", func(t *testing.T) {
		s := timedPlatformSnapshot(30*time.Minute,
			timedPlatformFact("p1", PlatformUnreadable, timedPlatformTime(10, 0)),
			timedPlatformFact("p2", PlatformUnreadable, timedPlatformTime(10, 0)),
			timedPlatformFact("p1", PlatformRateLimit, timedPlatformTime(9, 0)),
		)
		timedPlatformWant(t, timedPlatformRun(t, s),
			[]CauseKey{CausePlatformUnreadable, CausePlatformUnreadable},
			[]ids.ProjectID{"p1", "p2"},
			[]time.Time{timedPlatformAt(10, 0), timedPlatformAt(10, 0)})
	})

	t.Run("a project below the limit is not a candidate", func(t *testing.T) {
		s := timedPlatformSnapshot(30*time.Minute,
			timedPlatformFact("p1", PlatformUnreadable, timedPlatformTime(10, 45)),
			timedPlatformFact("p2", PlatformRateLimit, timedPlatformTime(10, 30)),
		)
		timedPlatformWant(t, timedPlatformRun(t, s), nil, nil, nil)
	})

	t.Run("a successful round and an invalid token are not judged", func(t *testing.T) {
		ok := timedPlatformFact("p1", PlatformOK, timedPlatformTime(9, 0))
		ok.LastRoundOK = true
		s := timedPlatformSnapshot(0, ok, timedPlatformFact("p2", PlatformTokenInvalid, timedPlatformTime(9, 0)))
		timedPlatformWant(t, timedPlatformRun(t, s), nil, nil, nil)
	})

	t.Run("token-invalid and service-down time is not counted", func(t *testing.T) {
		end := timedPlatformAt(10, 45)
		s := timedPlatformSnapshot(30*time.Minute, timedPlatformFact("p1", PlatformUnreadable, timedPlatformTime(10, 0)))
		s.Periods = []Period{
			timedPlatformPeriod(PeriodPlatformTokenInvalid, "p2", timedPlatformAt(10, 0), &end),
			timedPlatformPeriod(PeriodPlatformUnreadable, "p1", timedPlatformAt(10, 0), nil),
			timedPlatformPeriod(PeriodProjectPaused, "p1", timedPlatformAt(10, 0), &end),
		}
		timedPlatformWant(t, timedPlatformRun(t, s),
			[]CauseKey{CausePlatformUnreadable}, []ids.ProjectID{"p1"}, []time.Time{timedPlatformAt(10, 0)})

		s.Periods = append(s.Periods, timedPlatformPeriod(PeriodPlatformTokenInvalid, "p1", timedPlatformAt(10, 0), &end))
		timedPlatformWant(t, timedPlatformRun(t, s), nil, nil, nil)

		s.Periods = []Period{{Kind: PeriodServiceNotRunning, Start: timedPlatformAt(10, 0), End: &end}}
		timedPlatformWant(t, timedPlatformRun(t, s), nil, nil, nil)
	})

	t.Run("a project never observed successfully is timed from its open period", func(t *testing.T) {
		closed := timedPlatformAt(9, 30)
		s := timedPlatformSnapshot(30*time.Minute, timedPlatformFact("p1", PlatformRateLimit, nil))
		s.Periods = []Period{
			timedPlatformPeriod(PeriodPlatformUnreadable, "p1", timedPlatformAt(9, 0), &closed),
			timedPlatformPeriod(PeriodPlatformUnreadable, "p2", timedPlatformAt(9, 0), nil),
			{Kind: PeriodPlatformUnreadable, Scope: Object{Project: "p1", Kind: ObjectProject, ID: "main"}, Start: timedPlatformAt(9, 0)},
		}
		timedPlatformWant(t, timedPlatformRun(t, s), nil, nil, nil)

		s.Periods = append(s.Periods,
			timedPlatformPeriod(PeriodPlatformUnreadable, "p1", timedPlatformAt(10, 20), nil),
			timedPlatformPeriod(PeriodPlatformUnreadable, "p1", timedPlatformAt(10, 10), nil),
		)
		timedPlatformWant(t, timedPlatformRun(t, s),
			[]CauseKey{CausePlatformRateLimit}, []ids.ProjectID{"p1"}, []time.Time{timedPlatformAt(10, 10)})

		s.Now = timedPlatformAt(10, 40)
		timedPlatformWant(t, timedPlatformRun(t, s), nil, nil, nil)
	})

	t.Run("an unresolved limit is an error", func(t *testing.T) {
		s := timedPlatformSnapshot(0, timedPlatformFact("p1", PlatformUnreadable, timedPlatformTime(10, 0)))
		res, err := timedJudgePlatform(s, NewElapsed(s.Now, nil))
		if err == nil || len(res.Found) != 0 {
			t.Errorf("unresolved PlatformUnreadable limit: res %+v, err %v", res, err)
		}
	})
}
