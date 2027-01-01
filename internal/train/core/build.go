package core

import (
	"fmt"
	"slices"
	"time"
)

func stepKey(step BuildStep, e *BoardingEntry, b *Build) ActionKey {
	return ActionKey(fmt.Sprintf("%s/%d/%d", step, e.Sequence, b.Segment))
}

func segmentBranch(target BranchRef, id SegmentID) BranchRef {
	return BranchRef(fmt.Sprintf("train/%s/%d", target, id))
}

func (d *decider) cleanup(request CheckRequestRef, branch BranchRef) {
	d.actions = append(d.actions, Cleanup{
		keyed: keyed{ActionKey("cleanup/" + string(branch) + "/" + string(request))}, CheckRequest: request, Branch: branch,
	})
}

// advanceBuilding is step 7 of a round: move the build in progress one step, or else start the next build.
func (d *decider) advanceBuilding() {
	for i := range d.state.Entries {
		e := &d.state.Entries[i]
		if e.Build == nil {
			continue
		}
		// An alighted entry's step still runs on its build location: nothing else starts meanwhile.
		if e.Status != EntryBuilding {
			return
		}
		if !e.Held {
			d.advanceBuild(e)
			return
		}
		if !d.yieldsSlot(e) {
			return
		}
		d.requeueBuild(e)
		break
	}
	d.yieldTrain()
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
	b := &Build{Segment: d.state.NextSegment, Base: d.state.nextBase(), Step: StepFetch}
	d.state.NextSegment++
	b.StepKey = stepKey(StepFetch, e, b)
	e.Status, e.Since, e.Build = EntryBuilding, d.now, b
	d.actions = append(d.actions, Fetch{keyed: keyed{b.StepKey}, Location: e.Location, Target: d.state.Branch.Name})
}

func (d *decider) advanceBuild(e *BoardingEntry) {
	b := e.Build
	if b.StepKey != "" {
		return
	}
	switch b.Step {
	case StepFetch:
		if e.Fix != nil && e.Fix.Base == b.Base {
			b.Step, b.Tip = StepReplay, e.Fix.Tip
			d.advanceBuild(e)
			return
		}
		b.Step = StepReplay
		b.StepKey = stepKey(b.Step, e, b)
		d.actions = append(d.actions, Replay{
			keyed: keyed{b.StepKey}, Location: e.Location, Base: b.Base, Commits: e.Commits,
			Fix: clonePtr(e.Fix, FixedSegment.clone),
		})
	case StepReplay:
		b.Step = StepBasicCheck
		b.StepKey = stepKey(b.Step, e, b)
		d.actions = append(d.actions, RunBasicCheck{
			keyed: keyed{b.StepKey}, Location: e.Location, Tip: b.Tip,
			Command: d.state.Params.BasicCheckCommand, Credentials: slices.Clone(d.state.Params.BuildCredentials),
		})
	case StepBasicCheck:
		b.Step = StepPush
		b.StepKey = stepKey(b.Step, e, b)
		d.actions = append(d.actions, Push{
			keyed: keyed{b.StepKey}, Location: e.Location, Tip: b.Tip,
			Branch: segmentBranch(d.state.Branch.Name, b.Segment),
		})
	case StepPush:
		d.board(e)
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
		ID:       b.Segment,
		Entry:    e.Sequence,
		Position: s.nextPosition(),
		Base:     b.Base,
		Tip:      b.Tip,
		Branch:   b.Branch,
		Urgent:   e.Urgent,
	})
	d.setSegmentStatus(&s.Segments[len(s.Segments)-1], SegmentAwaitingCheck)
	e.Status, e.Since, e.Build = EntryOnTrain, d.now, nil
	d.events = append(d.events, Boarded{
		Unit: e.Unit, Approval: e.Approval, Segment: b.Segment, Base: b.Base, Tip: b.Tip, Branch: b.Branch,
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
