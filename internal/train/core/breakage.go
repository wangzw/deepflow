package core

import (
	"fmt"
	"slices"
)

// watchBreakage is step 4 of a round, carried out with the result of the observation: the conclusion of the checks
// of checked, the recorded tip the observation read them for, updates the breakage per "目标分支故障". Failures of
// infrastructure alone are retried up to MaxCheckRetries times per tip and are confirmed at the limit. A conclusion
// for a commit that is no longer the recorded tip, and one still pending, change nothing.
func (d *decider) watchBreakage(checked CommitRef, passed bool, failures []CheckFailure) {
	b := &d.state.Branch
	if checked != b.RecordedTip || !passed && len(failures) == 0 {
		return
	}
	if passed {
		d.tipPassed(checked)
		return
	}
	b.TipFailedChecks = nil
	for _, f := range failures {
		if !slices.Contains(b.TipFailedChecks, f.Check) {
			b.TipFailedChecks = append(b.TipFailedChecks, f.Check)
		}
	}
	if !slices.ContainsFunc(failures, notInfrastructure) && b.TipRetries < d.state.Params.MaxCheckRetries {
		b.TipRetries++
		d.actions = append(d.actions, RetryTipCheck{
			keyed: keyed{ActionKey(fmt.Sprintf("retry-tip/%s/%s/%d", b.Name, checked, b.TipRetries))}, Target: b.Name, Tip: checked,
		})
		return
	}
	if b.Broken && b.FailingCommit == checked {
		return
	}
	d.events = append(d.events, TargetBroken{
		Failures: cloneEach(failures, CheckFailure.clone), FailedCommit: checked, LastPassed: b.LastPassingCommit,
		LandedSince: slices.Clone(b.LandedSincePass), Continued: b.Broken,
	})
	b.Broken, b.FailingCommit = true, checked
}

func notInfrastructure(f CheckFailure) bool {
	switch f.Class {
	case FailureCancelled, FailureTimeout, FailureNotStarted:
		return false
	}
	return true
}

// countLanded counts unit u as landed since the last passing commit, and as landed during the breakage while the
// branch is broken.
func (d *decider) countLanded(u UnitRef) {
	b := &d.state.Branch
	b.LandedSincePass = append(b.LandedSincePass, u)
	if b.Broken {
		b.LandedWhileBroken++
	}
}

// tipPassed records that the checks of the recorded tip checked passed; during a breakage the branch recovers.
func (d *decider) tipPassed(checked CommitRef) {
	b := &d.state.Branch
	if b.Broken {
		var during []UnitRef
		if n := b.LandedWhileBroken; n > 0 {
			during = slices.Clone(b.LandedSincePass[len(b.LandedSincePass)-n:])
		}
		d.events = append(d.events, TargetRecovered{PassedCommit: checked, LandedDuring: during})
	}
	b.Broken, b.FailingCommit, b.LastPassingCommit, b.TipFailedChecks, b.TipRetries = false, "", checked, nil, 0
	b.LandedSincePass, b.LandedWhileBroken = nil, 0
}
