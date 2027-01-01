package core

import (
	"fmt"
	"slices"
	"time"
)

func stepKey(step BuildStep, e *BoardingEntry, b *Build) ActionKey {
	return ActionKey(fmt.Sprintf("%s/%d/%d", step, e.Sequence, b.Segment))
}

func segmentBranch(id SegmentID) BranchRef {
	return BranchRef(fmt.Sprintf("train/%d", id))
}

func (d *decider) cleanup(request CheckRequestRef, branch BranchRef) {
	d.actions = append(d.actions, Cleanup{
		keyed: keyed{ActionKey("cleanup/" + string(branch) + "/" + string(request))}, CheckRequest: request, Branch: branch,
	})
}

// advanceBuilding is step 7 of a round: move the build in progress one step, or else start the next build. While
// the target branch is broken, the build in progress, held or not, queues again once its step has ended.
func (d *decider) advanceBuilding() {
	d.forgetRemovedCredentials()
	for i := range d.state.Entries {
		e := &d.state.Entries[i]
		if e.Build == nil {
			continue
		}
		// An alighted entry's step still runs on its build location: nothing else starts meanwhile.
		if e.Status != EntryBuilding {
			return
		}
		switch {
		case d.state.Branch.Broken:
			if e.Build.StepKey != "" {
				return
			}
		case !e.Held:
			d.advanceBuild(e)
			return
		case !d.yieldsSlot(e):
			return
		}
		d.requeueBuild(e)
		break
	}
	if d.yieldTrain() {
		return
	}
	d.startBuild()
}

func (d *decider) startBuild() {
	if !d.state.buildMayStart() {
		return
	}
	e := d.state.queueHead()
	if e == nil || e.Held {
		return
	}
	e.Status, e.Since, e.StepFailures = EntryBuilding, d.now, 0
	d.newBuild(e)
	d.advanceBuild(e)
}

func (d *decider) newBuild(e *BoardingEntry) {
	e.Build = &Build{Segment: d.state.NextSegment, Base: d.state.nextBase(), CompareFetchedTip: d.state.headSegment() == nil}
	d.state.NextSegment++
}

func (d *decider) advanceBuild(e *BoardingEntry) {
	b := e.Build
	switch {
	case b.StepKey != "" || b.ContainsKey != "" || b.CredentialsKey != "":
		return
	case e.RestorePending:
		d.restore(e)
		return
	case b.Redo:
		b.Redo = false
		d.emitStep(e)
		return
	}
	switch b.Step {
	case "":
		b.Step = StepFetch
	case StepFetch:
		b.Step = StepReplay
	case StepReplay:
		b.Step = StepCredentials
		if d.state.Params.BasicCheckCommand == "" {
			b.Step = StepPush
		}
	case StepCredentials:
		b.Step = StepBasicCheck
	case StepBasicCheck:
		b.Step = StepPush
	case StepBaseCheck:
		if r := d.state.baseCheck(b.Base); r != nil {
			if d.reportBasicCheck(e, r) {
				return
			}
			b.Step = StepPush
		}
	case StepPush:
		d.board(e)
		return
	}
	d.emitStep(e)
}

func (d *decider) emitStep(e *BoardingEntry) {
	b := e.Build
	if b.Step == StepCredentials {
		if d.state.credentialsNeeded() {
			d.checkCredentials(e)
			return
		}
		b.Step = StepBasicCheck
	}
	b.StepKey = stepKey(b.Step, e, b)
	k := keyed{b.StepKey}
	switch b.Step {
	case StepFetch:
		d.actions = append(d.actions, Fetch{keyed: k, Location: e.Location, Target: d.state.Branch.Name})
	case StepReplay:
		d.actions = append(d.actions, Replay{
			keyed: k, Location: e.Location, Base: b.Base, Commits: e.Commits, Fix: clonePtr(e.Fix, FixedSegment.clone),
		})
	case StepBasicCheck, StepBaseCheck:
		onBase := b.Step == StepBaseCheck
		tip := b.Tip
		if onBase {
			tip = b.Base
		}
		d.actions = append(d.actions, RunBasicCheck{
			keyed: k, Location: e.Location, Tip: tip, Base: onBase,
			Command: d.state.Params.BasicCheckCommand, Credentials: slices.Clone(d.state.Params.BuildCredentials),
		})
	case StepPush:
		d.actions = append(d.actions, Push{
			keyed: k, Location: e.Location, Tip: b.Tip, Branch: segmentBranch(b.Segment),
		})
	}
}

// board puts the pushed segment on the train, or sends the entry back to the queue when what the build relied
// on has changed; while the project is paused it leaves the entry building.
func (d *decider) board(e *BoardingEntry) {
	b := e.Build
	s := &d.state
	if s.Paused {
		return
	}
	if b.Base != s.nextBase() || !s.dependenciesMet(e) || s.Branch.Broken {
		e.Status, e.Since, e.Build = EntryQueued, d.now, nil
		d.cleanup("", b.Branch)
		return
	}
	s.Segments = append(s.Segments, Segment{
		ID:           b.Segment,
		Entry:        e.Sequence,
		Position:     s.nextPosition(),
		Base:         b.Base,
		Tip:          b.Tip,
		Branch:       b.Branch,
		ChangedFiles: b.ChangedFiles,
		Urgent:       e.Urgent,
	})
	d.setSegmentStatus(&s.Segments[len(s.Segments)-1], SegmentAwaitingCheck)
	e.Status, e.Since, e.Build, e.StepFailures = EntryOnTrain, d.now, nil, 0
	d.events = append(d.events, Boarded{
		Unit: e.Unit, Approval: e.Approval, Segment: b.Segment, Base: b.Base, Tip: b.Tip, Branch: b.Branch,
		BasicCheckFailure: b.BasicCheckOutput,
	})
}

func (d *decider) setSegmentStatus(g *Segment, st SegmentStatus) {
	g.Status = st
	if g.StatusTimes == nil {
		g.StatusTimes = map[SegmentStatus]time.Time{}
	}
	g.StatusTimes[st] = d.now
}

// stepDone records the success of the script step in flight under key; it reports false for a key the state no
// longer waits for.
func (d *decider) stepDone(key ActionKey, record func(*Build)) bool {
	e := d.state.entryByStepKey(key)
	if e == nil {
		return false
	}
	record(e.Build)
	e.Build.StepKey = ""
	d.stepEnded(e)
	return true
}

func (s *State) entryByStepKey(key ActionKey) *BoardingEntry {
	for i := range s.Entries {
		if b := s.Entries[i].Build; b != nil && key != "" && b.StepKey == key {
			return &s.Entries[i]
		}
	}
	return nil
}

func (d *decider) pushDone(in PushDone) {
	if !d.stepDone(in.Key, func(b *Build) { b.Branch = in.Branch }) {
		d.cleanup("", in.Branch)
	}
}
