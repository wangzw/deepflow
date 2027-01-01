package core

import "slices"

func reasonKind(r ReportReason) ReportKind {
	switch r {
	case ReasonReplayConflict, ReasonBasicCheckFailed, ReasonCheckFailedInChange:
		return ReportAuthorNeeded
	}
	return ReportJudgementNeeded
}

func (s *State) reportByNumber(n ReportNumber) *TrainReport {
	for i := range s.Reports {
		if s.Reports[i].Number == n {
			return &s.Reports[i]
		}
	}
	return nil
}

// issueReport gives the entry a new report, which it waits for the answer to, and appends the report's event.
// Report numbers start at 1.
func (d *decider) issueReport(e *BoardingEntry, reason ReportReason, ev Evidence) {
	n := max(d.state.NextReport, 1)
	d.state.NextReport = n + 1
	d.state.Reports = append(d.state.Reports, TrainReport{
		Number: n, Entry: e.Sequence, Reason: reason, Evidence: ev.clone(), IssuedAt: d.now,
	})
	e.Report, e.Status, e.Since = n, EntryAwaitingAnswer, d.now
	detail := ReportDetail{Unit: e.Unit, Approval: e.Approval, Number: n, Reason: reason, Evidence: ev.clone()}
	if reasonKind(reason) == ReportAuthorNeeded {
		d.events = append(d.events, AuthorNeeded{detail})
	} else {
		d.events = append(d.events, JudgementNeeded{detail})
	}
}

func (d *decider) replayConflict(in ReplayConflict) {
	e := d.state.entryByStepKey(in.Key)
	if e == nil || e.Build.Step != StepReplay {
		return
	}
	e.Build.StepKey = ""
	if e.Status == EntryAlighted {
		d.stepEnded(e)
		return
	}
	base := e.Build.Base
	e.Build = nil
	d.issueReport(e, ReasonReplayConflict, Evidence{Base: base, ConflictCommits: in.Commits, ConflictFiles: in.Files})
	d.stepEnded(e)
}

// checkFailed applies rows 4 and 5 of the table of "合并段失败": a failed item in a file the segment changes needs
// the author, anything else needs a judgement.
func (d *decider) checkFailed(in CheckFailed) {
	g := d.state.segmentByKey(in.Key, func(g *Segment) ActionKey { return g.CheckKey })
	if g == nil || g.Status != SegmentChecking || g.CheckRequest == "" {
		return
	}
	g.CheckKey = ""
	d.setSegmentStatus(g, SegmentFailed)
	e := d.state.entryBySequence(g.Entry)
	if e == nil || e.Status != EntryOnTrain {
		return
	}
	reason, basis := ReasonCheckFailedUnclear, "no failed item is in a file the segment changes"
	for _, f := range in.Failures {
		if slices.ContainsFunc(f.Files, func(file string) bool { return slices.Contains(in.ChangedFiles, file) }) {
			reason, basis = ReasonCheckFailedInChange, "a failed item is in a file the segment changes"
			break
		}
	}
	d.issueReport(e, reason, Evidence{Base: g.Base, Failures: in.Failures, ChangedFiles: in.ChangedFiles, Basis: basis})
}

// expireFailures is the end of step 3 of a round: a failed segment on the train whose report is unanswered past
// the failure deadline is voided with the segments behind it; its entry keeps waiting and the report stays valid.
func (d *decider) expireFailures() {
	for _, i := range d.state.trainOrder() {
		g := &d.state.Segments[i]
		if g.Status != SegmentFailed {
			continue
		}
		e := d.state.entryBySequence(g.Entry)
		if e == nil || e.Status != EntryAwaitingAnswer || e.Held {
			continue
		}
		r := d.state.reportByNumber(e.Report)
		if r == nil || r.Answer != nil || d.now.Sub(r.IssuedAt)-r.Stopped < d.state.Params.FailureDeadline {
			continue
		}
		d.voidFrom(g, VoidDeadline, NextAwaitAnswer)
	}
}

func sameAnswer(a, b Answer) bool {
	if a.Kind != b.Kind || (a.Fix == nil) != (b.Fix == nil) {
		return false
	}
	return a.Fix == nil || a.Fix.Base == b.Fix.Base && a.Fix.Tip == b.Fix.Tip && slices.Equal(a.Fix.Fixes, b.Fix.Fixes)
}

// answer applies the answers with a fix and to rebuild, per "答复的规则": the boarding entry requeues with its
// sequence number, and its segment on the train is voided with the ones behind it.
func (d *decider) answer(number ReportNumber, a Answer) {
	r := d.state.reportByNumber(number)
	if r == nil {
		d.reject(ErrReportMismatch)
		return
	}
	e := d.state.entryBySequence(r.Entry)
	if e == nil {
		d.reject(ErrReportMismatch)
		return
	}
	if e.Status == EntryLanded || e.Status == EntryAlighted {
		d.reply = &Reply{Outcome: e.Status}
		return
	}
	if r.Answer != nil {
		if sameAnswer(*r.Answer, a) {
			d.reply = &Reply{}
		} else {
			d.reject(ErrReportMismatch)
		}
		return
	}
	if e.Status != EntryAwaitingAnswer || e.Report != number || a.Fix != nil && a.Fix.Tip == "" {
		d.reject(ErrAnswerNotApplicable)
		return
	}
	d.reply = &Reply{}
	a.Fix = clonePtr(a.Fix, FixedSegment.clone)
	r.Answer = &a
	if e.Held {
		// Its effect waits for the release; the entry holds the place its segments give it.
		e.Status, e.Since = EntryQueued, d.now
		if d.state.hasSegmentOnTrain(e.Sequence) {
			e.Status = EntryOnTrain
		}
		d.markBlocking()
		return
	}
	e.Report = 0
	if a.Fix != nil {
		e.Fix = clonePtr(a.Fix, FixedSegment.clone)
	}
	e.Status, e.Since = EntryQueued, d.now
	if g := d.state.firstSegment(e.Sequence); g != nil {
		d.voidFrom(g, VoidAnswer, NextRequeue)
	}
}
