package core

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

func (s *State) baseCheck(base CommitRef) *BaseCheck {
	for i := range s.BaseChecks {
		if s.BaseChecks[i].Base == base {
			return &s.BaseChecks[i]
		}
	}
	return nil
}

func (d *decider) fetchDone(in FetchDone) {
	e := d.state.entryByStepKey(in.Key)
	if e == nil {
		return
	}
	if br := &d.state.Branch; e.Build.CompareFetchedTip && e.Status != EntryAlighted {
		if in.Tip != br.RecordedTip {
			br.FetchedTip, br.FetchedAgainst = in.Tip, br.RecordedTip
		} else {
			br.FetchedTip, br.FetchedAgainst = "", ""
		}
		if in.Tip != br.RecordedTip || e.Build.Base != br.RecordedTip {
			e.Build.StepKey = ""
			d.requeueBuild(e)
			d.stepEnded(e)
			return
		}
	}
	d.stepDone(in.Key, func(b *Build) { b.CompareFetchedTip = false })
}

// basicCheckEnded records the result of the basic check in flight under key: a failure on the tip makes the check
// on the base the next step, and the result on the base is kept for every build on that base.
func (d *decider) basicCheckEnded(key ActionKey, passed bool, output string, notSwitchedBack bool) {
	e := d.state.entryByStepKey(key)
	if e == nil || key == restoreKey(e, e.Build) {
		return
	}
	b := e.Build
	switch {
	case b.Step == StepBaseCheck:
		// Keyed by the base alone, not the target branch: the project's target branches on that base share it.
		d.state.BaseChecks = append(d.state.BaseChecks, BaseCheck{Base: b.Base, Passed: passed})
	case b.Step != StepBasicCheck:
		return
	case !passed:
		b.Step, b.BasicCheckOutput = StepBaseCheck, output
	}
	if notSwitchedBack {
		d.restore(e)
		return
	}
	b.StepKey = ""
	d.stepEnded(e)
}

// reportBasicCheck reports the basic check that failed on the tip of e's build, given its result r on the base; it
// reports false when the build goes on to push.
func (d *decider) reportBasicCheck(e *BoardingEntry, r *BaseCheck) bool {
	b := e.Build
	basis := "the basic check passes on the base"
	if !r.Passed {
		if !slices.ContainsFunc(b.ChangedFiles, func(f string) bool { return strings.Contains(b.BasicCheckOutput, f) }) {
			return false
		}
		basis = "the basic check fails on the base too and its output names a file the segment changes"
	}
	d.reportBuild(e, ReasonBasicCheckFailed, Evidence{
		Base: b.Base, Output: b.BasicCheckOutput, ChangedFiles: b.ChangedFiles, Basis: basis,
	})
	return true
}

// reportBuild ends the build of e with a report.
func (d *decider) reportBuild(e *BoardingEntry, reason ReportReason, ev Evidence) {
	e.Build, e.StepFailures = nil, 0
	d.issueReport(e, reason, ev)
}

func containsKey(e *BoardingEntry, b *Build) ActionKey {
	return ActionKey(fmt.Sprintf("contains/%d/%d", e.Sequence, b.Segment))
}

func (d *decider) noChange(in NoChange) {
	e := d.state.entryByStepKey(in.Key)
	if e == nil || e.Build.Step != StepReplay {
		return
	}
	b := e.Build
	b.StepKey = ""
	if e.Status != EntryAlighted {
		var tips []CommitRef
		for _, g := range d.state.Segments {
			if g.Entry == e.Sequence && g.Status == SegmentVoided {
				tips = append(tips, g.Tip)
			}
		}
		if len(tips) == 0 {
			d.reportContentOnBase(e)
		} else {
			b.ContainsKey = containsKey(e, b)
			d.actions = append(d.actions, CheckContains{keyed: keyed{b.ContainsKey}, Target: d.state.Branch.Name, Commits: tips})
		}
	}
	d.stepEnded(e)
}

// containsChecked lands e by its voided segment whose tip the check found on the target branch, when the check ran
// against the recorded tip. Against another tip the entry queues again and waits, as after a fetch that found that
// tip, for the next observation, whose handling of the external change lands it.
func (d *decider) containsChecked(in ContainsChecked) {
	i := slices.IndexFunc(d.state.Entries, func(e BoardingEntry) bool {
		return e.Build != nil && in.Key != "" && e.Build.ContainsKey == in.Key
	})
	if i < 0 {
		return
	}
	e := &d.state.Entries[i]
	e.Build.ContainsKey = ""
	for i := range d.state.Segments {
		if g := &d.state.Segments[i]; g.Entry == e.Sequence && g.Status == SegmentVoided && slices.Contains(in.On, g.Tip) {
			if br := &d.state.Branch; in.Tip != br.RecordedTip {
				br.FetchedTip, br.FetchedAgainst = in.Tip, br.RecordedTip
				d.requeueBuild(e)
				return
			}
			d.landVoided(e, g)
			return
		}
	}
	d.reportContentOnBase(e)
}

func (d *decider) reportContentOnBase(e *BoardingEntry) {
	base := e.Build.Base
	unlanded := slices.ContainsFunc(d.state.Segments, func(g Segment) bool { return g.Tip == base && onTrain(g.Status) })
	d.reportBuild(e, ReasonContentOnBase, Evidence{Base: base, UnlandedInBase: unlanded})
}

// landVoided ends e as landed by its voided segment g, whose tip the recorded tip already contains, so the recorded
// tip stays.
func (d *decider) landVoided(e *BoardingEntry, g *Segment) {
	d.setSegmentStatus(g, SegmentLanded)
	g.VoidReason = ""
	d.recordLanded(e)
	e.Build, e.StepFailures = nil, 0
	e.Held, e.HeldAt, e.BlockingSince = false, time.Time{}, time.Time{}
	d.events = append(d.events, Landed{
		Unit: e.Unit, Approval: e.Approval, Segment: g.ID, Base: g.Base, Tip: g.Tip,
		CheckRequest: g.CheckRequest, CheckRequestLink: g.CheckRequestLink, Checks: slices.Clone(g.Checks),
	})
}
