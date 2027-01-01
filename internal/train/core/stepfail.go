package core

import "fmt"

func restoreKey(e *BoardingEntry, b *Build) ActionKey {
	return ActionKey(fmt.Sprintf("restore/%d/%d", e.Sequence, b.Segment))
}

// restore makes a restore of e's build location the script step in flight on it.
func (d *decider) restore(e *BoardingEntry) {
	e.RestorePending = true
	e.Build.StepKey = restoreKey(e, e.Build)
	d.actions = append(d.actions, Restore{keyed: keyed{e.Build.StepKey}, Location: e.Location})
}

func (d *decider) basicCheckDone(in BasicCheckDone) {
	if !in.NotSwitchedBack {
		d.stepDone(in.Key, func(*Build) {})
		return
	}
	if e := d.state.entryByStepKey(in.Key); e != nil {
		d.restore(e)
	}
}

func (d *decider) stepFailed(in StepFailed) {
	e := d.state.entryByStepKey(in.Key)
	if e == nil {
		return
	}
	if in.Key == restoreKey(e, e.Build) {
		d.restoreEnded(e, false, !in.NeverStarted)
		return
	}
	switch e.Build.Step {
	case StepFetch, StepPush:
		e.Build.StepKey, e.Build.Redo = "", true
		d.stepEnded(e)
		return
	}
	if e.Status == EntryBuilding {
		if !in.NeverStarted {
			e.StepFailures++
		}
		if e.StepFailures < d.state.Params.MaxStepFailures {
			d.newBuild(e)
		}
	}
	d.restore(e)
}

func (d *decider) restoreDone(in RestoreDone) {
	if e := d.state.entryByStepKey(in.Key); e != nil && in.Key == restoreKey(e, e.Build) {
		d.restoreEnded(e, in.Restored, true)
	}
}

// restoreEnded ends the restore in flight on e's build location; counted is false for a restore never confirmed
// to have started.
func (d *decider) restoreEnded(e *BoardingEntry, restored, counted bool) {
	e.Build.StepKey = ""
	if restored {
		e.RestorePending = false
	}
	handOver := e.Status == EntryAlighted || e.HoldYieldPending
	if !restored && counted && !handOver && e.StepFailures < d.state.Params.MaxStepFailures {
		e.StepFailures++
	}
	switch {
	case e.Status != EntryAlighted && e.StepFailures >= d.state.Params.MaxStepFailures:
		base := e.Build.Base
		e.Build, e.StepFailures = nil, 0
		d.issueReport(e, ReasonStepsKeepFailing, Evidence{Base: base, NotRestored: e.RestorePending})
	case !restored && !handOver:
		d.restore(e)
		return
	}
	d.stepEnded(e)
}
