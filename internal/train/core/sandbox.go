package core

import (
	"fmt"
	"slices"
)

func (s *State) credentialsNeeded() bool {
	return s.Params.BasicCheckCommand != "" && len(s.Params.BuildCredentials) > 0
}

func (s *State) entryByCredentialsKey(key ActionKey) *BoardingEntry {
	for i := range s.Entries {
		if b := s.Entries[i].Build; b != nil && key != "" && b.CredentialsKey == key {
			return &s.Entries[i]
		}
	}
	return nil
}

func (d *decider) checkCredentials(e *BoardingEntry) {
	b := e.Build
	b.CredentialsKey = stepKey(StepCredentials, e, b)
	d.actions = append(d.actions, CheckCredentials{
		keyed: keyed{b.CredentialsKey}, Names: slices.Clone(d.state.Params.BuildCredentials),
	})
}

// stepRan clears the conditions of the project sandbox that a result of the script step in flight disproves; a basic
// check that ran had its build credentials.
func (d *decider) stepRan(in Input) {
	var key ActionKey
	basicCheck := false
	switch in := in.(type) {
	case FetchDone:
		key = in.Key
	case ReplayDone:
		key = in.Key
	case NoChange:
		key = in.Key
	case ReplayConflict:
		key = in.Key
	case PushDone:
		key = in.Key
	case RestoreDone:
		key = in.Key
	case BasicCheckDone:
		key, basicCheck = in.Key, true
	case BasicCheckFailed:
		key, basicCheck = in.Key, true
	}
	if d.state.entryByStepKey(key) == nil {
		return
	}
	d.state.Sandbox.RefusedMount = ""
	if basicCheck {
		d.state.Sandbox.MissingCredentials = nil
	}
}

func (d *decider) sandboxResumed(in SandboxResumed) {
	if p := d.state.YieldPreparation; p != nil && in.Key != "" && p.ResumeKey == in.Key {
		p.ResumeKey, p.Resumed = "", true
		d.state.Sandbox.RefusedMount = ""
	}
}

func (d *decider) credentialsPresent(in CredentialsPresent) {
	p := d.state.YieldPreparation
	switch e := d.state.entryByCredentialsKey(in.Key); {
	case e != nil:
		e.Build.CredentialsKey = ""
	case p != nil && in.Key != "" && p.CredentialsKey == in.Key:
		p.CredentialsKey, p.CredentialsChecked = "", true
	default:
		return
	}
	d.state.Sandbox.MissingCredentials = nil
}

func (d *decider) actionBlocked(in ActionBlocked) {
	step, check := d.state.entryByStepKey(in.Key), d.state.entryByCredentialsKey(in.Key)
	p := d.state.YieldPreparation
	resume := p != nil && in.Key != "" && p.ResumeKey == in.Key
	prepCheck := p != nil && in.Key != "" && p.CredentialsKey == in.Key
	if step == nil && check == nil && !resume && !prepCheck {
		return
	}
	d.recordBlocked(in)
	switch {
	case step != nil:
		step.Build.StepKey = ""
		if in.Key != restoreKey(step, step.Build) {
			step.Build.Redo = true
		}
		d.stepEnded(step)
	case check != nil:
		check.Build.CredentialsKey, check.Build.Redo = "", true
	case resume:
		p.ResumeKey = ""
	default:
		p.CredentialsKey = ""
	}
}

// recordBlocked records the condition that in reports; SandboxUnusable is appended for a directory other than the
// recorded one, or for a missing credential not recorded as missing.
func (d *decider) recordBlocked(in ActionBlocked) {
	s := &d.state.Sandbox
	switch in.Cause {
	case BlockMountRefused:
		if s.RefusedMount == in.Directory {
			return
		}
		s.RefusedMount = in.Directory
		d.events = append(d.events, SandboxUnusable{Cause: in.Cause, Directory: in.Directory})
	case BlockCredentialsMissing:
		known := !slices.ContainsFunc(in.Credentials, func(n string) bool { return !slices.Contains(s.MissingCredentials, n) })
		s.MissingCredentials = slices.Clone(in.Credentials)
		if !known {
			d.events = append(d.events, SandboxUnusable{Cause: in.Cause, Credentials: slices.Clone(in.Credentials)})
		}
	}
}

func (d *decider) forgetRemovedCredentials() {
	s := &d.state.Sandbox
	s.MissingCredentials = slices.DeleteFunc(s.MissingCredentials, func(n string) bool {
		return !slices.Contains(d.state.Params.BuildCredentials, n)
	})
	if len(s.MissingCredentials) == 0 {
		s.MissingCredentials = nil
	}
}

// prepared reports whether the project sandbox was resumed and the build credentials checked for voiding from first
// for head, emitting what is still missing; a preparation for other segments or another entry is replaced.
func (d *decider) prepared(first SegmentID, head SequenceNumber) bool {
	p := d.state.YieldPreparation
	if p == nil || p.Entry != head || p.Segment != first {
		p = &YieldPreparation{Entry: head, Segment: first}
		d.state.YieldPreparation = p
	}
	if !p.Resumed && p.ResumeKey == "" {
		p.ResumeKey = ActionKey(fmt.Sprintf("yield_resume/%d/%d", head, first))
		d.actions = append(d.actions, ResumeSandbox{keyed: keyed{p.ResumeKey}})
	}
	need := d.state.credentialsNeeded()
	if need && !p.CredentialsChecked && p.CredentialsKey == "" {
		p.CredentialsKey = ActionKey(fmt.Sprintf("yield_credentials/%d/%d", head, first))
		d.actions = append(d.actions, CheckCredentials{
			keyed: keyed{p.CredentialsKey}, Names: slices.Clone(d.state.Params.BuildCredentials),
		})
	}
	if !p.Resumed || need && !p.CredentialsChecked {
		return false
	}
	d.state.YieldPreparation = nil
	return true
}
