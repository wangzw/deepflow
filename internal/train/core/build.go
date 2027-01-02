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

// advanceBuilding is step 7 of a round: move the build in progress one step, and start the next build when there is
// none or that step ended it by boarding, queueing again or reporting. While the target branch is broken, the urgent
// entries on the train are dealt with first, a build that is not urgent queues again once its step has ended, and a
// held urgent build does so once another urgent entry can start. While the project is paused no build moves on.
func (d *decider) advanceBuilding() {
	d.forgetRemovedCredentials()
	broken := d.state.Branch.Broken
	if broken {
		d.urgeOnTrain()
	}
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
		case broken && !e.Build.Urgent:
			if e.Build.StepKey != "" {
				return
			}
		case !e.Held:
			if !d.state.Paused {
				d.advanceBuild(e)
			}
			if e.Build != nil {
				return
			}
		case broken:
			if e.Build.StepKey != "" || d.state.urgentNext() == nil {
				return
			}
		case !d.yieldsSlot(e):
			return
		}
		if e.Build != nil {
			d.requeueBuild(e)
		}
		break
	}
	if d.yieldTrain() {
		return
	}
	d.startBuild()
}

// resumeBuild runs when the hold or the pause that kept e's build waiting is lifted. A build whose base has changed,
// the recorded tip for an urgent build and the next base otherwise, is given up and the entry queues again; while
// its step still runs the build goes on and boarding checks the base.
func (d *decider) resumeBuild(e *BoardingEntry) {
	b := e.Build
	if e.Status != EntryBuilding || b == nil || b.StepKey != "" {
		return
	}
	base := d.state.nextBase()
	if b.Urgent {
		base = d.state.Branch.RecordedTip
	}
	if b.Base != base {
		d.requeueBuild(e)
	}
}

// startBuild starts the next build: while the target branch is broken the urgent one, on the recorded tip;
// otherwise the queue head's, on the next base.
func (d *decider) startBuild() {
	s := &d.state
	var e *BoardingEntry
	urgent := s.Branch.Broken
	switch {
	case urgent:
		e = s.urgentNext()
	case s.buildMayStart():
		e = s.queueHead()
	}
	if e == nil || e.Held {
		return
	}
	e.Status, e.Since, e.StepFailures = EntryBuilding, d.now, 0
	d.newBuild(e, urgent)
	d.advanceBuild(e)
}

// newBuild gives e a new build, at its first step, the fetch, to be issued as it is, and allocates its segment
// identifier: an urgent build on the recorded tip, otherwise a build on the next base.
func (d *decider) newBuild(e *BoardingEntry, urgent bool) {
	base := d.state.nextBase()
	if urgent {
		base = d.state.Branch.RecordedTip
	}
	e.Build = &Build{
		Segment: d.state.NextSegment, Base: base, Step: StepFetch, Redo: true, Urgent: urgent,
		CompareFetchedTip: urgent || d.state.headSegment() == nil,
	}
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
// on has changed. An urgent segment waits while a segment on the train has a landing intent, and voids every
// segment on the train as it boards.
func (d *decider) board(e *BoardingEntry) {
	b := e.Build
	s := &d.state
	switch {
	case b.Urgent && (b.Base != s.Branch.RecordedTip || !s.dependenciesLanded(e) || !s.Branch.Broken),
		!b.Urgent && (b.Base != s.nextBase() || !s.dependenciesMet(e) || s.Branch.Broken):
		e.Status, e.Since, e.Build = EntryQueued, d.now, nil
		d.cleanup("", b.Branch)
		return
	case b.Urgent:
		if slices.ContainsFunc(s.Segments, func(g Segment) bool { return onTrain(g.Status) && g.Landing != "" }) {
			return
		}
		d.voidTrain(VoidDisplacedByUrgent)
	}
	s.Segments = append(s.Segments, Segment{
		ID:           b.Segment,
		Entry:        e.Sequence,
		Position:     s.nextPosition(),
		Base:         b.Base,
		Tip:          b.Tip,
		Branch:       b.Branch,
		ChangedFiles: b.ChangedFiles,
		Urgent:       b.Urgent,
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
