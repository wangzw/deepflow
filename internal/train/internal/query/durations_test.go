package query

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// durationSegment is segment number of entry number, built from minute
// build to minute boarded, in state with the given check runs (a run with
// end -1 has not ended) and state times.
func durationSegment(number int64, build, boarded int, state train.SegmentState, runs [][2]int, times map[train.SegmentState]int) store.SegmentRecord {
	s := segment(projA, number, number)
	s.BuildStartedAt, s.State = minutes(build), state
	s.StateTimes = store.StateTimes{train.SegmentAwaitingCheck: minutes(boarded)}
	for st, m := range times {
		s.StateTimes[st] = minutes(m)
	}
	for _, r := range runs {
		run := train.CheckRun{Name: "ci", StartedAt: minutes(r[0])}
		if r[1] >= 0 {
			run.EndedAt = minutes(r[1])
		}
		s.Checks = append(s.Checks, run)
	}
	return s
}

func failureReport(number int64, classes ...train.FailureClass) store.ReportRecord {
	r := store.ReportRecord{
		Project: projA, Number: train.ReportNumber(number), Entry: number, Segment: number,
		Kind: train.ReportNeedsJudgement, Reason: train.ReasonCheckFailedUnrelated, IssuedAt: minutes(60),
	}
	for _, c := range classes {
		r.Evidence.FailedChecks = append(r.Evidence.FailedChecks, train.FailedCheck{Name: "ci", Class: c})
	}
	return r
}

// TestDurationsExclusions checks which segments the build and check
// durations count, their start and end, the selection by end time at both
// edges of the half-open range, the target filter and the order.
func TestDurationsExclusions(t *testing.T) {
	f := newFixture(t)
	passed, failed, voided := train.SegmentPassed, train.SegmentFailed, train.SegmentVoided
	segments := []store.SegmentRecord{
		durationSegment(1, 0, 10, passed, [][2]int{{12, 20}, {13, 25}}, map[train.SegmentState]int{passed: 25}),
		durationSegment(2, 5, 30, failed, [][2]int{{31, 40}}, map[train.SegmentState]int{failed: 40}),
		durationSegment(3, 10, 20, passed, [][2]int{{21, 30}, {35, 50}}, map[train.SegmentState]int{passed: 50}),
		durationSegment(4, 0, 40, failed, [][2]int{{41, 45}}, map[train.SegmentState]int{failed: 45}),
		durationSegment(5, 1, 15, failed, [][2]int{{16, 22}}, map[train.SegmentState]int{failed: 22}),
		durationSegment(6, 2, 16, train.SegmentChecking, [][2]int{{17, -1}}, nil),
		durationSegment(7, 3, 17, voided, [][2]int{{18, 19}}, map[train.SegmentState]int{voided: 19}),
		durationSegment(8, 0, 1, passed, [][2]int{{1, 2}}, map[train.SegmentState]int{passed: 2}),
	}
	segments[2].Retries = 1
	segments[7].Target = "dev"
	var records []any
	for n := int64(1); n <= 9; n++ {
		e := entry(projA, n)
		if n == 8 {
			e.Target = "dev"
		}
		if n == 9 {
			e.State, e.Build = train.EntryBuilding, &store.Build{Segment: 9, Base: commit('c'), Step: train.ActionReplay}
		}
		records = append(records, e)
	}
	for _, s := range segments {
		records = append(records, s)
	}
	records = append(records, failureReport(2, train.FailureTestOrCode, train.FailureTimeout),
		failureReport(4, train.FailureTestOrCode, train.FailureCancelled))
	f.put(f.first, records...)
	other := entry(projB, 1)
	otherSegment := durationSegment(1, 0, 10, passed, [][2]int{{12, 20}}, map[train.SegmentState]int{passed: 20})
	otherSegment.Project = projB
	f.put(f.first, other, otherSegment)

	build := func(n int64, start, end int) train.BuildDuration {
		target := "main"
		if n == 8 {
			target = "dev"
		}
		return train.BuildDuration{Project: projA, Target: target, Unit: unitOf(n), Segment: store.SegmentIDOf(n), Start: minutes(start), End: minutes(end)}
	}
	check := func(n int64, start, end int) train.CheckDuration {
		b := build(n, start, end)
		return train.CheckDuration(b)
	}
	none := time.Time{}
	for _, c := range []struct {
		name         string
		target       string
		since, until time.Time
		builds       []train.BuildDuration
		checks       []train.CheckDuration
	}{
		{
			name: "everything", since: none, until: none,
			builds: []train.BuildDuration{
				build(8, 0, 1), build(1, 0, 10), build(5, 1, 15), build(6, 2, 16),
				build(7, 3, 17), build(3, 10, 20), build(2, 5, 30), build(4, 0, 40),
			},
			checks: []train.CheckDuration{check(8, 1, 2), check(1, 12, 25), check(2, 31, 40)},
		},
		{
			name: "half-open range", since: minutes(20), until: minutes(40),
			builds: []train.BuildDuration{build(3, 10, 20), build(2, 5, 30)},
			checks: []train.CheckDuration{check(1, 12, 25)},
		},
		{
			name: "range on check ends", since: minutes(25), until: minutes(40),
			builds: []train.BuildDuration{build(2, 5, 30)},
			checks: []train.CheckDuration{check(1, 12, 25)},
		},
		{
			name: "until only", until: minutes(3),
			builds: []train.BuildDuration{build(8, 0, 1)},
			checks: []train.CheckDuration{check(8, 1, 2)},
		},
		{
			name: "since only", since: minutes(26),
			builds: []train.BuildDuration{build(2, 5, 30), build(4, 0, 40)},
			checks: []train.CheckDuration{check(2, 31, 40)},
		},
		{
			name: "target", target: "dev",
			builds: []train.BuildDuration{build(8, 0, 1)},
			checks: []train.CheckDuration{check(8, 1, 2)},
		},
	} {
		filter := train.Filter{Project: projA, Target: c.target, Since: c.since, Until: c.until}
		builds, err := f.queries.BuildDurations(f.first, nil, filter)
		if err != nil {
			t.Errorf("%s: BuildDurations: %v", c.name, err)
		}
		checkEqual(t, c.name+": build durations", builds, c.builds)
		checks, err := f.queries.CheckDurations(f.first, nil, filter)
		if err != nil {
			t.Errorf("%s: CheckDurations: %v", c.name, err)
		}
		checkEqual(t, c.name+": check durations", checks, c.checks)
	}

	builds, err := f.queries.BuildDurations(f.second, nil, train.Filter{Project: projA})
	if err != nil || len(builds) != 0 {
		t.Errorf("other tenant: BuildDurations = %v, %v; want none", builds, err)
	}
	checks, err := f.queries.CheckDurations(f.second, nil, train.Filter{Project: projA})
	if err != nil || len(checks) != 0 {
		t.Errorf("other tenant: CheckDurations = %v, %v; want none", checks, err)
	}
}

// TestFilterRejected checks that the queries taking a filter refuse a
// project that is not a canonical identifier and a Since after Until with
// ErrInvalidRequest naming the field, and accept an empty range.
func TestFilterRejected(t *testing.T) {
	f := newFixture(t)
	queries := map[string]func(train.Filter) error{
		"BuildDurations": func(flt train.Filter) error {
			_, err := f.queries.BuildDurations(f.first, nil, flt)
			return err
		},
		"CheckDurations": func(flt train.Filter) error {
			_, err := f.queries.CheckDurations(f.first, nil, flt)
			return err
		},
		"UnavailablePeriods": func(flt train.Filter) error {
			_, err := f.queries.UnavailablePeriods(f.first, nil, flt)
			return err
		},
	}
	for name, query := range queries {
		for _, c := range []struct {
			filter train.Filter
			fields []string
		}{
			{train.Filter{Project: "project-a"}, []string{"Filter.Project"}},
			{train.Filter{}, []string{"Filter.Project"}},
			{train.Filter{Project: projA, Since: minutes(2), Until: minutes(1)}, []string{"Filter.Since"}},
			{train.Filter{Project: "A", Since: minutes(2), Until: minutes(1)}, []string{"Filter.Project", "Filter.Since"}},
		} {
			err := query(c.filter)
			if !errors.Is(err, train.ErrInvalidRequest) {
				t.Errorf("%s(%+v) = %v, want ErrInvalidRequest", name, c.filter, err)
				continue
			}
			for _, field := range c.fields {
				if !strings.Contains(err.Error(), field) {
					t.Errorf("%s(%+v) = %v, want it to name %s", name, c.filter, err, field)
				}
			}
		}
		if err := query(train.Filter{Project: projA, Since: minutes(1), Until: minutes(1)}); err != nil {
			t.Errorf("%s with an empty range: %v", name, err)
		}
	}
}
