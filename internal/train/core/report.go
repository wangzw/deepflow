package core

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
