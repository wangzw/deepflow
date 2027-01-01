package core

import (
	"slices"
	"time"
)

// Apply handles one operation or action result at time now and returns the decision. It does not modify s. A
// result whose ActionKey s no longer waits for leaves the state unchanged and yields at most cleanup actions.
func Apply(s State, in Input, now time.Time) Decision {
	d := &decider{state: s.Clone(), now: now}
	d.stepRan(in)
	switch in := in.(type) {
	case Submit:
		d.submit(in)
	case Update:
		d.update(in)
	case FetchDone:
		d.fetchDone(in)
	case ReplayDone:
		d.stepDone(in.Key, func(b *Build) { b.Tip, b.ChangedFiles = in.Tip, slices.Clone(in.ChangedFiles) })
	case NoChange:
		d.noChange(in)
	case ContainsChecked:
		d.containsChecked(in)
	case BasicCheckDone:
		d.basicCheckEnded(in.Key, true, "", in.NotSwitchedBack)
	case BasicCheckFailed:
		d.basicCheckEnded(in.Key, false, in.Output, in.NotSwitchedBack)
	case StepFailed:
		d.stepFailed(in)
	case RestoreDone:
		d.restoreDone(in)
	case SandboxResumed:
		d.sandboxResumed(in)
	case CredentialsPresent:
		d.credentialsPresent(in)
	case ActionBlocked:
		d.actionBlocked(in)
	case PushDone:
		d.pushDone(in)
	case CheckStartDone:
		d.checkStartDone(in)
	case CheckConcluded:
		d.checkConcluded(in)
	case CheckRetried:
		d.checkRetried(in)
	case FastForwardDone:
		d.fastForwardDone(in)
	case TipReadDone:
		d.tipReadDone(in)
	case LandedPageChecked:
		d.landedPageChecked(in)
	case ReplayConflict:
		d.replayConflict(in)
	case CheckFailed:
		d.checkFailed(in)
	case Alight:
		d.alight(in)
	case Hold:
		d.hold(in)
	case Release:
		d.release(in)
	case Pause:
		d.pause()
	case Resume:
		d.resume()
	case FixAnswer:
		d.answer(in.Report, Answer{Kind: AnswerFix, Fix: &in.Fix})
	case RebuildAnswer:
		d.answer(in.Report, Answer{Kind: AnswerRebuild})
	case RetryAnswer:
		d.answer(in.Report, Answer{Kind: AnswerRetry})
	case WaiveAnswer:
		d.answer(in.Report, Answer{Kind: AnswerWaive, Waiver: &Waiver{Reason: in.Reason, By: in.By, Report: in.Report}})
	case WaitForAheadAnswer:
		d.answer(in.Report, Answer{Kind: AnswerWaitForAhead})
	case LandAsLandedAnswer:
		d.answer(in.Report, Answer{Kind: AnswerLandAsLanded})
	}
	// An observation this input answered, or outdated by moving the recorded tip, is replaced at once.
	if s.Branch.TipRead != "" && d.state.Branch.TipRead == "" {
		d.observe()
	}
	d.updateDeadlineClocks()
	return d.decision()
}

// Round runs one round of processing of the target branch at time now and returns the decision. It does not
// modify s. Checks start within s.Capacity, and the returned state's grant is lowered by what they use.
func Round(s State, now time.Time) Decision {
	d := &decider{state: s.Clone(), now: now}
	// Keep this order: each step relies on the observation, conclusions and landings of the steps before it. The
	// result of the observation carries steps 1, 2 and 4 out when it comes back. Step 7 may turn the head segment
	// urgent during a breakage, so step 5 runs once more after it.
	d.readTip()
	d.settleAnswers()
	d.collectConclusions()
	d.landHead()
	d.startChecks()
	d.advanceBuilding()
	d.landHead()
	d.markBlocking()
	d.updateDeadlineClocks()
	return d.decision()
}

type decider struct {
	state   State
	now     time.Time
	events  []Event
	actions []Action
	reply   *Reply
	// updated tells that the decision has recorded a new tip, so it has made its update of the recorded tip.
	updated bool
}

func (d *decider) decision() Decision {
	return Decision{State: d.state, Events: d.events, Actions: d.actions, Reply: d.reply}
}

// readTip is step 1 of a round: report the entries that need it while the target branch is missing, and observe
// the branch unless an observation is in flight.
func (d *decider) readTip() {
	if d.state.Branch.Missing {
		d.reportMissing(false)
	}
	if d.state.Branch.TipRead == "" {
		d.observe()
	}
}
