package reconcile

import "errors"

// timedJudgeTrain judges the rows 构建过久, 检查过久 and 动作受阻 of train's
// own work in design-reconcile "停滞的清单". It produces Found and Candidates
// only.
func timedJudgeTrain(s Snapshot, el Elapsed) (TimedResult, error) {
	var res TimedResult
	var errs []error

	entries := make(map[string]TrainEntryFact, len(s.Train.Entries))
	for _, e := range s.Train.Entries {
		entries[e.Object.ID] = e
	}
	blocked := make(map[string]bool, len(s.Train.Blocked))
	for _, b := range s.Train.Blocked {
		blocked[b.Entry.ID] = true
	}

	for _, e := range s.Train.Entries {
		if e.State != EntryBuilding || blocked[e.Object.ID] {
			continue
		}
		if err := timedJudgeBuild(&res, s, el, e); err != nil {
			errs = append(errs, err)
		}
	}
	for _, sg := range s.Train.Segments {
		if sg.State != SegmentChecking || sg.CheckStartedAt == nil {
			continue
		}
		if err := timedJudgeCheck(&res, s, el, entries, sg); err != nil {
			errs = append(errs, err)
		}
	}
	for _, b := range s.Train.Blocked {
		if err := timedJudgeBlocked(&res, s, el, entries, b); err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		return TimedResult{}, errors.Join(errs...)
	}
	return res, nil
}

// timedJudgeBuild judges the build of the segment of entry e, which is in
// state building and has no blocked action of its own.
func timedJudgeBuild(res *TimedResult, s Snapshot, el Elapsed, e TrainEntryFact) error {
	project := e.Object.Project
	limit, err := timedLimit(s.Limits, project, timedLimitSegmentBuild)
	if err != nil {
		return err
	}
	key, err := SegmentBuildKey(e.Object.ID)
	if err != nil {
		return err
	}
	kinds := []PeriodKind{PeriodSandboxBackendUnreachable, PeriodPlatformUnreadable, PeriodProjectPaused, PeriodHold}
	if !e.Urgent {
		kinds = append(kinds, PeriodTargetBranchFault)
	}
	ex := timedExclusion(project, e.Branch, e.Unit, kinds...)
	timedDueOrCandidate(res, timedAnomaly(key, Affected{
		Object: e.Object, Waiting: e.Waits, Since: e.Since,
	}), el.Waited(e.Since, ex), limit)
	return nil
}

// timedJudgeCheck judges the check of segment sg, which is in state checking
// and has started.
func timedJudgeCheck(res *TimedResult, s Snapshot, el Elapsed, entries map[string]TrainEntryFact, sg SegmentFact) error {
	project := sg.Object.Project
	limit, err := timedLimit(s.Limits, project, timedLimitSegmentCheck)
	if err != nil {
		return err
	}
	key, err := SegmentCheckKey(sg.Object.ID)
	if err != nil {
		return err
	}
	// A segment whose entry is not in the Snapshot has no unit to hold.
	ex := timedExclusion(project, "", entries[sg.Entry.ID].Unit,
		PeriodPlatformUnreadable, PeriodProjectPaused, PeriodHold)
	start := *sg.CheckStartedAt
	timedDueOrCandidate(res, timedAnomaly(key, Affected{
		Object: sg.Object, Since: start,
	}), el.Waited(start, ex), limit)
	return nil
}

// timedJudgeBlocked judges a blocked action of train. Its entry may be
// missing from the Snapshot (the clean-up of an ended entry); then the
// exclusions that need the entry do not apply.
func timedJudgeBlocked(res *TimedResult, s Snapshot, el Elapsed, entries map[string]TrainEntryFact, b BlockedActionFact) error {
	project := b.Entry.Project
	e, found := entries[b.Entry.ID]
	if found && timedWaitsForUser(b.Cause, e.Unit, s.Ledger.Pending) {
		return nil
	}
	limit, err := timedLimit(s.Limits, project, timedLimitActionBlocked)
	if err != nil {
		return err
	}
	key, err := timedActionKey(b.ID, b.Cause)
	if err != nil {
		return err
	}
	kinds := []PeriodKind{PeriodProjectPaused}
	if b.NeedsPlatform {
		kinds = append(kinds, PeriodPlatformUnreadable)
	}
	if b.NeedsSandbox {
		kinds = append(kinds, PeriodSandboxBackendUnreachable)
	}
	a := Affected{Object: b.Entry, Since: b.FirstFailureAt, LastError: b.LastError}
	ex := timedExclusion(project, "", "", kinds...)
	if found {
		a.Waiting = e.Waits
		ex.Item = e.Unit
		ex.Kinds = append(ex.Kinds, PeriodHold)
		if !e.Urgent && (b.Step == BlockedStepBuild || b.Step == BlockedStepLand) {
			ex.Kinds = append(ex.Kinds, PeriodTargetBranchFault)
			ex.Branch = e.Branch
		}
	}
	timedDueOrCandidate(res, timedAnomaly(key, a), el.Waited(b.FirstFailureAt, ex), limit)
	return nil
}
