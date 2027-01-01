package query

import (
	"context"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// BuildDurations returns, as train.Reader.BuildDurations does, the time from
// the start of each segment's build to its boarding, for the segments whose
// boarding lies in f's range, the oldest boarding first.
func (q *Queries) BuildDurations(ctx context.Context, tx *gorm.DB, f train.Filter) ([]train.BuildDuration, error) {
	if err := checkFilter(f); err != nil {
		return nil, err
	}
	segments, err := q.store.Segments(ctx, tx, segmentFilter(f))
	if err != nil {
		return nil, err
	}
	var spans []span
	for _, s := range segments {
		if boarded := s.StateTimes[train.SegmentAwaitingCheck]; !boarded.IsZero() {
			spans = append(spans, span{segment: s, start: s.BuildStartedAt, end: boarded})
		}
	}
	return q.durations(ctx, tx, f, spans)
}

// CheckDurations returns, as train.Reader.CheckDurations does, the time from
// the earliest start to the latest end of each counted segment's first check
// whose end lies in f's range, the oldest end first.
func (q *Queries) CheckDurations(ctx context.Context, tx *gorm.DB, f train.Filter) ([]train.CheckDuration, error) {
	if err := checkFilter(f); err != nil {
		return nil, err
	}
	// Read the reports before the segments: with a nil tx they are separate
	// transactions, and a report read first on a segment that has not retried
	// can only be about its first check.
	reports, err := q.store.Reports(ctx, tx, store.ReportFilter{Projects: []ids.ProjectID{f.Project}})
	if err != nil {
		return nil, err
	}
	segments, err := q.store.Segments(ctx, tx, segmentFilter(f))
	if err != nil {
		return nil, err
	}
	failures := make(map[int64][]train.FailedCheck)
	for _, r := range reports {
		if r.Segment != 0 {
			failures[r.Segment] = append(failures[r.Segment], r.Evidence.FailedChecks...)
		}
	}
	var spans []span
	for _, s := range segments {
		if sp, ok := firstCheck(s, failures[s.Number]); ok {
			spans = append(spans, sp)
		}
	}
	builds, err := q.durations(ctx, tx, f, spans)
	if err != nil {
		return nil, err
	}
	var checks []train.CheckDuration
	for _, d := range builds {
		checks = append(checks, train.CheckDuration(d))
	}
	return checks, nil
}

// span is a period of a segment's life.
type span struct {
	segment    store.SegmentRecord
	start, end time.Time
}

// firstCheck returns the span of s's first check and whether the check
// durations count it; failures are those s's reports show. Without a retry,
// a failed state time means the first conclusion failed even when a waiver
// passed s later.
func firstCheck(s store.SegmentRecord, failures []train.FailedCheck) (span, bool) {
	if s.Retries != 0 || len(s.Checks) == 0 {
		return span{}, false
	}
	sp := span{segment: s}
	for _, c := range s.Checks {
		if c.EndedAt.IsZero() {
			return span{}, false
		}
		if sp.start.IsZero() || c.StartedAt.Before(sp.start) {
			sp.start = c.StartedAt
		}
		if c.EndedAt.After(sp.end) {
			sp.end = c.EndedAt
		}
	}
	if !s.StateTimes[train.SegmentFailed].IsZero() {
		cancelled := func(c train.FailedCheck) bool { return c.Class == train.FailureCancelled }
		return sp, len(failures) > 0 && !slices.ContainsFunc(failures, cancelled)
	}
	return sp, !s.StateTimes[train.SegmentPassed].IsZero()
}

// durations keeps the spans whose end lies in f's range, the oldest end
// first and in segment order when equal, with each segment's unit.
func (q *Queries) durations(ctx context.Context, tx *gorm.DB, f train.Filter, spans []span) ([]train.BuildDuration, error) {
	spans = slices.DeleteFunc(spans, func(sp span) bool {
		return (!f.Since.IsZero() && sp.end.Before(f.Since)) || (!f.Until.IsZero() && !sp.end.Before(f.Until))
	})
	if len(spans) == 0 {
		return nil, nil
	}
	slices.SortStableFunc(spans, func(a, b span) int { return a.end.Compare(b.end) })
	seqs := make([]int64, 0, len(spans))
	for _, sp := range spans {
		seqs = append(seqs, sp.segment.Entry)
	}
	entries, err := q.store.Entries(ctx, tx, store.EntryFilter{Projects: []ids.ProjectID{f.Project}, Seqs: seqs})
	if err != nil {
		return nil, err
	}
	rs := newRecords(entries, nil, nil)
	durations := make([]train.BuildDuration, len(spans))
	for i, sp := range spans {
		durations[i] = train.BuildDuration{
			Project: f.Project, Target: sp.segment.Target, Unit: rs.entries[sp.segment.Entry].Unit,
			Segment: store.SegmentIDOf(sp.segment.Number), Start: sp.start, End: sp.end,
		}
	}
	return durations, nil
}

func segmentFilter(f train.Filter) store.SegmentFilter {
	return store.SegmentFilter{Projects: []ids.ProjectID{f.Project}, Targets: targets(f.Target)}
}
