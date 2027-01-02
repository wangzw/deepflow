package core

import (
	"slices"
	"strings"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// SessionOf returns the newest session of role on o that has not ended. The
// newest is the one whose newest run in the snapshot began last, whether or
// not that run confirmed its start; a session without a run is older than
// every session with one, and equal starts go to the greater identifier,
// which for sessions without a run is the one created last.
func (s *Snapshot) SessionOf(o ObjectRef, role port.SessionKind) (ids.SessionID, *SessionView, bool) {
	var (
		bestID ids.SessionID
		best   *SessionView
		bestAt time.Time
		bestOK bool
	)
	began := map[ids.SessionID]time.Time{}
	for _, r := range s.Runs {
		if r == nil {
			continue
		}
		if at, ok := began[r.Session]; !ok || r.StartedAt.After(at) {
			began[r.Session] = r.StartedAt
		}
	}
	for id, v := range s.Sessions {
		if v == nil || v.Ended || v.Role != role || v.Object != o {
			continue
		}
		at, known := began[id]
		switch {
		case best == nil:
		case known != bestOK:
			if !known {
				continue
			}
		case !at.Equal(bestAt):
			if at.Before(bestAt) {
				continue
			}
		case id < bestID:
			continue
		}
		bestID, best, bestAt, bestOK = id, v, at, known
	}
	return bestID, best, best != nil
}

// RunsOf returns the runs not ended of o's sessions, whatever their role,
// ordered by start and then identifier.
func (s *Snapshot) RunsOf(o ObjectRef) []RunView {
	var runs []RunView
	for _, r := range s.Runs {
		if r == nil || r.Ended {
			continue
		}
		if v := s.Sessions[r.Session]; v != nil && v.Object == o {
			runs = append(runs, *r)
		}
	}
	slices.SortFunc(runs, func(a, b RunView) int {
		if c := a.StartedAt.Compare(b.StartedAt); c != 0 {
			return c
		}
		return strings.Compare(string(a.ID), string(b.ID))
	})
	return runs
}

// CountInvalidRuns counts the runs of one session without a valid result in a
// row, going back from the newest run ended after since (design-flow
// "启动、恢复和结束会话", the outcome table). No result, an invalid result and
// a lost run count; a lost run that never confirmed its start, a server error,
// a stop without a result, an expired login, a rate limit and a run that did
// not start neither count nor end the count; a valid result, whether the run
// ended with it or was stopped after writing it, ends the count unless
// unconcluded holds its run, which then counts. Runs not ended are skipped and
// the order of runs does not matter.
func CountInvalidRuns(runs []port.RunInfo, since time.Time, unconcluded map[ids.RunID]bool) int {
	ended := make([]port.RunInfo, 0, len(runs))
	for _, r := range runs {
		if r.Outcome != nil && !r.EndedAt.IsZero() && r.EndedAt.After(since) {
			ended = append(ended, r)
		}
	}
	slices.SortFunc(ended, func(a, b port.RunInfo) int {
		if c := b.EndedAt.Compare(a.EndedAt); c != 0 {
			return c
		}
		return strings.Compare(string(b.ID), string(a.ID))
	})
	n := 0
	for _, r := range ended {
		switch r.Outcome.Kind {
		case port.OutcomeNoResult, port.OutcomeInvalidResult:
			n++
		case port.OutcomeLost:
			if !r.Outcome.NeverConfirmedStarted {
				n++
			}
		case port.OutcomeValidResult, port.OutcomeStopped:
			if r.Outcome.Kind == port.OutcomeStopped && r.Outcome.Result == nil {
				continue
			}
			if !unconcluded[r.ID] {
				return n
			}
			n++
		}
	}
	return n
}

// SessionAtLimit reports whether the session of role on o has reached the
// limit of runs without a valid result: an open no-valid-result stall about o
// names a session of role on o.
func SessionAtLimit(s *Snapshot, o ObjectRef, role port.SessionKind) bool {
	for _, st := range s.ProjectView.Stalls {
		if st.Kind != flow.StallNoValidResult || st.Object != o {
			continue
		}
		if v := s.Sessions[st.Session]; v != nil && v.Role == role && v.Object == o {
			return true
		}
	}
	return false
}

// RunStallsCleared returns the writes that clear the stall records of run
// about o that end with the run, the run-silent and the run-not-stopping one
// (design-flow "错误与失败语义").
func RunStallsCleared(o ObjectRef, run ids.RunID) []FlowWrite {
	return []FlowWrite{
		StallWrite{Kind: flow.StallRunSilent, Object: o, Run: run, Cleared: true},
		StallWrite{Kind: flow.StallRunNotStopping, Object: o, Run: run, Cleared: true},
	}
}
