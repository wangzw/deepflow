package query

import (
	"cmp"
	"slices"

	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// records indexes one project's records for the conversions: entries by
// sequence number, reports by number, and the segment each entry has on the
// train.
type records struct {
	entries map[int64]store.EntryRecord
	reports map[train.ReportNumber]store.ReportRecord
	onTrain map[int64]train.SegmentID
}

func newRecords(entries []store.EntryRecord, segments []store.SegmentRecord, reports []store.ReportRecord) records {
	rs := records{
		entries: make(map[int64]store.EntryRecord, len(entries)),
		reports: make(map[train.ReportNumber]store.ReportRecord, len(reports)),
		onTrain: make(map[int64]train.SegmentID),
	}
	for _, e := range entries {
		rs.entries[e.Seq] = e
	}
	for _, r := range reports {
		rs.reports[r.Number] = r
	}
	for _, s := range segments {
		if !ended(s.State) {
			rs.onTrain[s.Entry] = store.SegmentIDOf(s.Number)
		}
	}
	return rs
}

func ended(s train.SegmentState) bool {
	return s == train.SegmentLanded || s == train.SegmentVoided
}

// entry converts e without what needs the core's state: queue position,
// waits, the display reason, unmet dependencies and the base wait's held
// units.
func (rs records) entry(e store.EntryRecord) train.EntryView {
	v := train.EntryView{
		ID: store.EntryIDOf(e.Seq), Unit: e.Unit, Approval: e.Approval, Target: e.Target,
		State: e.State, StateSince: e.StateSince, Urgent: e.Urgent, Priority: e.Priority, Seq: e.Seq,
		Range: e.Range, BuildLocation: e.Location, Held: e.Held, HeldSince: e.HeldAt,
		BlockingSince: e.BlockingSince, Segment: rs.onTrain[e.Seq],
		SubmittedAt: e.SubmittedAt, EndedAt: e.EndedAt,
	}
	if r, ok := rs.reports[e.Report]; ok && r.AnsweredAt.IsZero() {
		report := reportView(r)
		v.OpenReport = &report
	}
	if e.LandAsLandedBase != "" && e.EndedAt.IsZero() {
		v.BaseWait = &train.BaseWait{Base: e.LandAsLandedBase}
	}
	return v
}

// segment converts s without its waits and check queue position.
func (rs records) segment(s store.SegmentRecord) train.SegmentView {
	e := rs.entries[s.Entry]
	v := train.SegmentView{
		ID: store.SegmentIDOf(s.Number), Entry: store.EntryIDOf(s.Entry), Unit: e.Unit, Approval: e.Approval,
		Target: s.Target, Position: s.Position, Base: s.Base, Tip: s.Tip, Branch: s.Branch,
		BranchLink: s.BranchLink, State: s.State, Urgent: s.Urgent, Checks: s.Checks, Retries: s.Retries,
		WaitingForAhead: s.WaitingForAhead, LandingIntent: s.LandingKey != "", VoidReason: s.VoidReason,
		States: stateTimes(s.StateTimes), BuildStartedAt: s.BuildStartedAt,
	}
	if ended(s.State) {
		v.Position = 0
	}
	if s.CheckRequestRef != "" {
		v.CheckRequest = &train.CheckRequestRef{Ref: s.CheckRequestRef, Link: s.CheckRequestLink}
	}
	if s.WaiverReport != 0 {
		v.Waiver = &train.Waiver{
			Reason: s.WaiverReason, By: s.WaiverBy, Report: s.WaiverReport,
			Evidence: rs.reports[s.WaiverReport].Evidence,
		}
	}
	return v
}

var segmentStates = []train.SegmentState{
	train.SegmentAwaitingCheck, train.SegmentChecking, train.SegmentPassed,
	train.SegmentFailed, train.SegmentLanded, train.SegmentVoided,
}

// stateTimes lists t by time, and states entered at the same time in the
// order of segmentStates.
func stateTimes(t store.StateTimes) []train.StateTime {
	if len(t) == 0 {
		return nil
	}
	states := make([]train.StateTime, 0, len(t))
	for state, at := range t {
		states = append(states, train.StateTime{State: state, At: at})
	}
	slices.SortFunc(states, func(a, b train.StateTime) int {
		return cmp.Or(a.At.Compare(b.At),
			cmp.Compare(slices.Index(segmentStates, a.State), slices.Index(segmentStates, b.State)),
			cmp.Compare(a.State, b.State))
	})
	return states
}

// blocked converts a, an action that fails consecutively. Its kind is the
// failing call's recorded in Step when a observes a tip and Step names a
// declared kind.
func (rs records) blocked(a store.ActionRecord) train.BlockedAction {
	kind := a.Kind
	if step := train.ActionKind(a.Step); a.Kind == train.ActionReadTip && slices.Contains(train.ActionKinds(), step) {
		kind = step
	}
	return train.BlockedAction{
		ID: string(a.Key), Kind: kind, Project: a.Project, Target: a.Target, Unit: rs.entries[a.Entry].Unit,
		Entry: store.EntryIDOf(a.Entry), Segment: store.SegmentIDOf(a.Segment),
		FirstFailedAt: a.FirstFailedAt, Attempts: a.Attempts, Class: a.BlockedClass,
		Directory: a.BlockedDirectory, Credentials: a.BlockedCredentials, LastError: a.LastError,
	}
}

func reportView(r store.ReportRecord) train.ReportView {
	return train.ReportView{
		Number: r.Number, Kind: r.Kind, Reason: r.Reason, IssuedAt: r.IssuedAt, Evidence: r.Evidence,
		CanRetry: r.CanRetry, CanWaive: r.CanWaive, Answer: r.AnswerKind, AnsweredAt: r.AnsweredAt,
	}
}

func periodView(p store.PeriodRecord) train.UnavailablePeriod {
	return train.UnavailablePeriod{Project: p.Project, Target: p.Target, Reason: p.Reason, Start: p.StartedAt, End: p.EndedAt}
}

func sandboxCondition(s *store.SandboxRecord) *train.SandboxCondition {
	if s == nil {
		return nil
	}
	return &train.SandboxCondition{Cause: s.Cause, Directory: s.Directory, Credentials: s.Credentials}
}
