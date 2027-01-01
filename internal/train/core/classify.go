package core

import (
	"fmt"
	"slices"
	"time"
)

// checkFailed takes over a failed conclusion; the failure of a segment whose entry is not on the train only fails
// the segment.
func (d *decider) checkFailed(in CheckFailed) {
	g := d.state.segmentByKey(in.Key, func(g *Segment) ActionKey { return g.CheckKey })
	if g == nil || g.Status != SegmentChecking || g.CheckRequest == "" {
		return
	}
	g.CheckKey = ""
	e := d.state.entryBySequence(g.Entry)
	if in.RequestClosed {
		d.requestClosed(g, e, in)
		return
	}
	g.Checks, g.FailedChecks = slices.Clone(in.Checks), failedCheckNames(in.Failures)
	d.state.Branch.CheckUsage = len(in.Checks)
	d.setSegmentStatus(g, SegmentFailed)
	if e == nil || e.Status != EntryOnTrain {
		return
	}
	if infrastructureFailure(in.Failures) && g.Retries < d.state.Params.MaxCheckRetries {
		g.RetryDue = true
		return
	}
	reason, basis := d.state.classify(g, in)
	d.issueReport(e, reason, Evidence{
		Base: g.Base, Failures: in.Failures, ChangedFiles: in.ChangedFiles, Basis: basis,
		Retryable: retryable(in.Failures), Waivable: !d.state.Branch.WaiveRefused,
	})
}

// classify gives the reason and basis of the report on the failure of g by the first row of the table of "合并段失败"
// that matches, the first row only once the retries reached the limit.
func (s *State) classify(g *Segment, in CheckFailed) (ReportReason, string) {
	fs := in.Failures
	switch {
	case infrastructureFailure(fs):
		return ReasonRetriesExhausted, "every failed item was cancelled, timed out or did not start, and the retries reached the limit"
	case slices.ContainsFunc(fs, func(f CheckFailure) bool { return !f.Retryable }):
		return ReasonCheckNotRetryable, "a failed item cannot be retried"
	case len(fs) == 0:
		return ReasonCheckFailedUnclear, "the evidence names no failed item"
	case slices.ContainsFunc(fs, func(f CheckFailure) bool { return f.Class != FailureTestOrCode && !infrastructure(f.Class) }):
		return ReasonCheckFailedUnclear, "a failed item has no class"
	}
	if where, ok := s.failingElsewhere(g, fs); ok {
		return ReasonCheckFailedUnclear, where
	}
	unknown := false
	for _, f := range fs {
		switch {
		case f.Class != FailureTestOrCode:
		case !f.FilesKnown:
			unknown = true
		case slices.ContainsFunc(f.Files, func(file string) bool { return slices.Contains(in.ChangedFiles, file) }):
			return ReasonCheckFailedInChange, "a failed item is in a file the segment changes"
		}
	}
	if unknown {
		return ReasonCheckFailedUnclear, "no failed item is in a file the segment changes, and the files of a failed test or code are unknown"
	}
	return ReasonCheckFailedUnclear, "no failed item is in a file the segment changes"
}

// failingElsewhere names where a check that failed on g also fails: a segment ahead of g, front first, or the
// recorded tip of the target branch.
func (s *State) failingElsewhere(g *Segment, fs []CheckFailure) (string, bool) {
	for _, f := range fs {
		for _, i := range s.trainOrder() {
			a := &s.Segments[i]
			if a.Position >= g.Position || !slices.Contains(a.FailedChecks, f.Check) {
				continue
			}
			var unit UnitRef
			if e := s.entryBySequence(a.Entry); e != nil {
				unit = e.Unit
			}
			return fmt.Sprintf("check %s also fails on the segment of %s ahead", f.Check, unit), true
		}
		if slices.Contains(s.Branch.TipFailedChecks, f.Check) {
			return fmt.Sprintf("check %s also fails on the tip of the target branch", f.Check), true
		}
	}
	return "", false
}

func (d *decider) requestClosed(g *Segment, e *BoardingEntry, in CheckFailed) {
	report := e != nil && e.Status != EntryAwaitingAnswer
	d.voidFrom(g, VoidCheckRequestClosed, NextAwaitAnswer)
	if report {
		d.issueReport(e, ReasonCheckRequestClosed, Evidence{
			Base: g.Base, Failures: in.Failures, ChangedFiles: in.ChangedFiles,
			Basis: "the check request was closed outside the train",
		})
	}
}

func (d *decider) checkRetried(in CheckRetried) {
	g := d.state.segmentByKey(in.Key, func(g *Segment) ActionKey { return g.CheckKey })
	if g == nil || g.Status != SegmentFailed {
		return
	}
	g.CheckKey, g.PolledAt = "", time.Time{}
	d.setSegmentStatus(g, SegmentChecking)
}

func failedCheckNames(fs []CheckFailure) []string {
	var names []string
	for _, f := range fs {
		names = append(names, f.Check)
	}
	slices.Sort(names)
	return slices.Compact(names)
}

func retryable(fs []CheckFailure) bool {
	return !slices.ContainsFunc(fs, func(f CheckFailure) bool { return !f.Retryable })
}

// infrastructureFailure tells whether fs matches the first row of the table of "合并段失败".
func infrastructureFailure(fs []CheckFailure) bool {
	return len(fs) > 0 && retryable(fs) && !slices.ContainsFunc(fs, func(f CheckFailure) bool { return !infrastructure(f.Class) })
}

func infrastructure(c FailureClass) bool {
	return c == FailureCancelled || c == FailureTimeout || c == FailureNotStarted
}
