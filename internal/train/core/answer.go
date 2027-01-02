package core

import "slices"

func sameAnswer(a, b Answer) bool {
	if a.Kind != b.Kind || (a.Fix == nil) != (b.Fix == nil) || (a.Waiver == nil) != (b.Waiver == nil) {
		return false
	}
	if a.Waiver != nil && *a.Waiver != *b.Waiver {
		return false
	}
	return a.Fix == nil || a.Fix.Base == b.Fix.Base && a.Fix.Tip == b.Fix.Tip && slices.Equal(a.Fix.Fixes, b.Fix.Fixes)
}

// notApplicable tells why report r does not accept answer a, per "答复的规则"; empty when it does.
func (s *State) notApplicable(r *TrainReport, a Answer) NotApplicableReason {
	if a.Kind == AnswerWaive && (a.Waiver == nil || a.Waiver.Reason == "" || a.Waiver.By == "") {
		return WaiveIncomplete
	}
	switch r.Reason {
	case ReasonCheckFailedInChange, ReasonCheckFailedUnclear, ReasonCheckNotRetryable, ReasonRetriesExhausted:
		switch {
		case a.Kind == AnswerLandAsLanded:
			return NotAcceptedForReason
		case (a.Kind == AnswerRetry || a.Kind == AnswerWaitForAhead) && !r.Evidence.Retryable:
			return NotRetryable
		case a.Kind == AnswerWaive && (!r.Evidence.Waivable || s.Branch.WaiveRefused):
			return WaiveRefused
		}
	case ReasonLandingRefused:
		if a.Kind == AnswerWaive || a.Kind == AnswerLandAsLanded {
			return NotAcceptedForReason
		}
	default:
		if a.Kind != AnswerFix && a.Kind != AnswerRebuild && (a.Kind != AnswerLandAsLanded || r.Reason != ReasonContentOnBase) {
			return NotAcceptedForReason
		}
	}
	return ""
}

// answer records answer a to report number and carries it out. While the boarding entry is held or the project
// paused, the answer is only recorded; settle carries it out once neither holds.
func (d *decider) answer(number ReportNumber, a Answer) {
	r := d.state.reportByNumber(number)
	var e *BoardingEntry
	if r != nil {
		e = d.state.entryBySequence(r.Entry)
	}
	switch {
	case e == nil:
		d.reject(ErrReportMismatch)
		return
	case ended(e):
		d.reply = &Reply{Outcome: e.Status}
		return
	case r.Answer != nil:
		if sameAnswer(*r.Answer, a) {
			d.reply = &Reply{}
		} else {
			d.reject(ErrReportMismatch)
		}
		return
	}
	reason := NotAcceptedForReason
	if e.Status == EntryAwaitingAnswer && e.Report == number && (a.Fix == nil || a.Fix.Tip != "") {
		reason = d.state.notApplicable(r, a)
	}
	if reason != "" {
		d.reject(NotApplicableError{Reason: reason})
		return
	}
	onTheTrain := d.state.hasSegmentOnTrain(e.Sequence)
	retries := a.Kind == AnswerRetry || a.Kind == AnswerWaive || a.Kind == AnswerWaitForAhead
	d.reply = &Reply{AsRebuild: retries && !onTheTrain}
	a.Fix, a.Waiver = clonePtr(a.Fix, FixedSegment.clone), clonePtr(a.Waiver, identity[Waiver])
	r.Answer = &a
	if e.Held || d.state.Paused {
		// The entry holds the place its segments give it until the answer is carried out.
		e.Status, e.Since = EntryQueued, d.now
		if onTheTrain {
			e.Status = EntryOnTrain
		}
		d.markBlocking()
		return
	}
	d.carryOut(e, r)
}

// carryOut carries out the recorded answer of report r to boarding entry e. Fix and rebuild void the entry's
// segment and requeue the entry; retry, waive and wait for ahead put it back on the train, or requeue it when its
// segment was voided after the report; land as landed judges the report's base now, as settleBase does.
func (d *decider) carryOut(e *BoardingEntry, r *TrainReport) {
	a := r.Answer
	e.Report = 0
	g := d.state.firstSegment(e.Sequence)
	switch {
	case a.Kind == AnswerLandAsLanded:
		e.Status, e.Since, e.LandAsLandedBase = EntryQueued, d.now, r.Evidence.Base
		d.settleBase(e)
	case a.Kind == AnswerFix || a.Kind == AnswerRebuild || g == nil:
		if a.Fix != nil {
			e.Fix = clonePtr(a.Fix, FixedSegment.clone)
		}
		e.Status, e.Since = EntryQueued, d.now
		if g != nil {
			d.voidFrom(g, VoidAnswer, NextRequeue)
		}
	default:
		e.Status, e.Since = EntryOnTrain, d.now
		switch a.Kind {
		case AnswerRetry:
			g.RetryDue = g.Status == SegmentFailed
		case AnswerWaive:
			g.Waiver = clonePtr(a.Waiver, identity[Waiver])
			d.setSegmentStatus(g, SegmentPassed)
		case AnswerWaitForAhead:
			g.WaitingForAhead = true
		}
	}
}

// settleAnswers is part of step 1 of a round: it settles every boarding entry, then makes due the retry of the
// head segment that waits for the segments ahead, unless the branch is broken and the segment is not urgent.
func (d *decider) settleAnswers() {
	for i := range d.state.Entries {
		d.settle(&d.state.Entries[i])
	}
	if g := d.state.headSegment(); g != nil && g.WaitingForAhead && (!d.state.Branch.Broken || g.Urgent) {
		g.WaitingForAhead = false
		g.RetryDue = g.Status == SegmentFailed
	}
}

// settle carries out what waited for boarding entry e to be neither held nor in a paused project: its recorded
// answer, or the end of its wait for a land-as-landed base.
func (d *decider) settle(e *BoardingEntry) {
	if e.Held || d.state.Paused || !e.unfinished() {
		return
	}
	if r := d.state.reportByNumber(e.Report); r != nil && r.Answer != nil {
		d.carryOut(e, r)
	} else if e.Status == EntryQueued && e.LandAsLandedBase != "" {
		d.settleBase(e)
	}
}

// settleBase judges e's land-as-landed base per "答复的规则": a base on the target branch ends e as landed; a base
// with a segment on the train keeps e waiting, except while the target branch is broken and e is urgent, since an
// urgent entry does not wait for a base that has not landed during a breakage; any other base, with a voided
// segment or rolled back or deleted with the target branch, makes e a plain queued entry, to be built again.
func (d *decider) settleBase(e *BoardingEntry) {
	b := e.LandAsLandedBase
	switch {
	case d.state.baseOnTarget(b):
		d.endAsLanded(e)
	case e.Urgent && d.state.Branch.Broken,
		!slices.ContainsFunc(d.state.Segments, func(g Segment) bool { return g.Tip == b && onTrain(g.Status) }):
		e.LandAsLandedBase = ""
	}
}

// baseLanded tells whether commit b is the recorded tip or the tip of a landed segment.
func (s *State) baseLanded(b CommitRef) bool {
	return b == s.Branch.RecordedTip ||
		slices.ContainsFunc(s.Segments, func(g Segment) bool { return g.Tip == b && g.Status == SegmentLanded })
}

// baseOnTarget tells whether commit b is on the target branch as far as s knows. The branch must exist; b is on it
// as the recorded tip, as the tip of a landed segment whose landing stands, or as a commit no segment has as its
// tip, which a build took as the recorded tip, unless a rollback walk runs: the walk checks landed tips alone.
func (s *State) baseOnTarget(b CommitRef) bool {
	if s.Branch.Missing {
		return false
	}
	if b == s.Branch.RecordedTip {
		return true
	}
	built := false
	for i := range s.Segments {
		if g := &s.Segments[i]; g.Tip == b {
			built = true
			if g.Status == SegmentLanded && s.landingStands(g.Entry) {
				return true
			}
		}
	}
	return !built && s.Branch.Walk == nil
}

// landingStands tells whether the landed tip of entry seq is taken to be on the target branch: it was not reported
// gone, and a rollback walk in progress has checked it and not found it gone.
func (s *State) landingStands(seq SequenceNumber) bool {
	e, w := s.entryBySequence(seq), s.Branch.Walk
	return e != nil && !e.GoneReported &&
		(w == nil || e.LandedAt >= w.Below && !slices.ContainsFunc(w.Gone, func(g GoneUnit) bool { return g.Entry == seq }))
}

func (d *decider) endAsLanded(e *BoardingEntry) {
	d.recordLanded(e)
	d.events = append(d.events, Landed{Unit: e.Unit, Approval: e.Approval, Base: e.LandAsLandedBase, AsLanded: true})
}
