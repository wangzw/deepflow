package credentials

import (
	"errors"
	"maps"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

var errNoResult = errors.New("flow credentials: a bound write lacks the result of the write it follows")

// foundReason is the reason of the release of a hold whose credentials the
// second reading of the credential directory found.
const foundReason = "credentials found in the credential directory"

func engineBy(reason string) port.By {
	return port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Reason: reason}
}

// unique returns names without repeats, in their order.
func unique(names []string) []string {
	var out []string
	for _, n := range names {
		if n != "" && !slices.Contains(out, n) {
			out = append(out, n)
		}
	}
	return out
}

// missingNames returns the names a start that did not start for lack of
// credentials found missing, and false for an input that is not such a start.
func missingNames(in core.Input) ([]string, bool) {
	switch p := in.Payload.(type) {
	case core.RunInput:
		o := p.Outcome
		return unique(o.MissingCredentials), o.Kind == port.OutcomeNotStarted && o.NotStartedReason == port.NotStartedCredentialsMissing
	case core.ActionResultInput:
		c, err := core.DecodeCredentialsMissing(p.Outcome)
		return unique(c.Names), err == nil
	}
	return nil, false
}

func defect(row string, why string) core.Plan {
	return core.Plan{Row: row, Verdict: core.VerdictStall, Stall: &core.StallNote{Detail: why}}
}

// standingBuild reports whether p is a pending item about a build credential
// of the project that is not withdrawn; an answered one still stands.
func standingBuild(p port.PendingValue) bool {
	return p.Subject.Credential != "" && !p.Withdrawn
}

// BuildMissing returns the writes for build credentials that cannot be
// obtained (design-flow "授权和对外动作"): one pending item about the
// project, its subject the first name, its question naming all, stopping only
// the action that needs them. It returns nothing for no names, and while a
// pending item about a build credential stands, answered or not, so the
// project has one at most. No hold is placed; the actions that need the
// credentials stay.
func BuildMissing(s *core.Snapshot, names []string) []port.LedgerWrite {
	names = unique(names)
	if len(names) == 0 || slices.ContainsFunc(s.ProjectView.Pendings, standingBuild) {
		return nil
	}
	list := strings.Join(names, ", ")
	return []port.LedgerWrite{port.RaisePending{
		Subject:  port.PendingSubject{Project: s.Project, Credential: names[0]},
		Kind:     port.PendingKindBlocker,
		Stops:    port.PendingStopsAction,
		Question: "The build credentials " + list + " declared in the policy cannot be read from the credential directory. Are the files in place?",
		Background: "Engineer sessions and the basic checks need the build credentials. Until they can be read, " +
			"no engineer session starts and the basic checks do not run; the actions that need them are kept.",
		Options: []string{
			"Placed: the engine reads the credential directory again and lets the kept actions run when every name is found.",
			"Not provided: remove the names from the policy parameters; the engine withdraws this item and lets the kept actions run.",
		},
		By: engineBy("build credentials could not be obtained"),
	}}
}

// missingUnit handles a start of a unit's engineer that did not start for
// lack of credentials. Names no grant would carry, declared in the policy as
// build credentials, raise the project's one pending item. The others are
// named by the plan: a pending item about the unit, a hold waiting for it
// and the hold's mark, unless a hold waits for all of them already. The work
// to hand the engineer stays where it is, and nothing is counted.
func missingUnit(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
	names, ok := missingNames(in)
	u := s.Units[ids.ItemID(object.ID)]
	if !ok || len(names) == 0 || u == nil {
		return defect(rowUnit, "input is not a start that found credentials missing, or names none, or its unit is not held")
	}
	var grant, build []string
	for _, n := range names {
		if slices.Contains(s.ProjectView.Policy.BuildCredentials, n) {
			build = append(build, n)
		} else {
			grant = append(grant, n)
		}
	}
	p := core.Plan{Row: rowUnit, Verdict: core.VerdictApply}
	core.Fragment{Ledger: BuildMissing(s, build)}.AppendTo(&p)
	if len(grant) > 0 && !waitedFor(u, grant) {
		grantChain(s, ids.ItemID(object.ID), u, grant).AppendTo(&p)
	}
	return p
}

// missingOther handles the same input for a session that is not an
// engineer's: no row gives it a meaning, so it is a defect.
func missingOther(_ *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	row := rowOf(nameRestart)
	names, ok := missingNames(in)
	if !ok {
		return defect(row, "input is not a start that found credentials missing")
	}
	return defect(row, "a session other than an engineer's did not start for lack of credentials: "+strings.Join(names, ", "))
}

func isCredentialHold(h port.Hold) bool {
	return h.ReleasedAt == nil && h.Reason == string(flow.HoldAwaitingPending)
}

// waitedFor reports whether an open hold of the unit waits for every one of
// names.
func waitedFor(u *core.UnitView, names []string) bool {
	for _, h := range u.Ledger.Holds {
		if !isCredentialHold(h) {
			continue
		}
		have := u.Flow.Engine.Holds[h.ID].Credentials
		if len(have) > 0 && !slices.ContainsFunc(names, func(n string) bool { return !slices.Contains(have, n) }) {
			return true
		}
	}
	return false
}

// notProvidedBefore reports whether the user answered before that some of
// names would not be provided: a hold marked with one of them waited for a
// pending item the user answered, and it was not released because the files
// were found.
func notProvidedBefore(u *core.UnitView, names []string) bool {
	for _, h := range u.Ledger.Holds {
		if h.Awaiting.Pending == "" || (h.ReleasedAt != nil && h.ReleaseReason == foundReason) {
			continue
		}
		if !slices.ContainsFunc(u.Flow.Engine.Holds[h.ID].Credentials, func(n string) bool { return slices.Contains(names, n) }) {
			continue
		}
		for _, p := range u.Ledger.Pendings {
			if p.ID == h.Awaiting.Pending && p.Answered && !p.Withdrawn {
				return true
			}
		}
	}
	return false
}

// grantChain returns the writes for names a grant would have carried: the
// pending item, the hold that waits for it, and the hold's mark in the
// unit's engine record. The mark carries the open train report when the
// engineer was being resumed to handle it.
func grantChain(s *core.Snapshot, unit ids.ItemID, u *core.UnitView, names []string) core.Fragment {
	list := strings.Join(names, ", ")
	by := engineBy("credentials the plan names could not be obtained")
	background := "The plan of this unit names credentials that no grant in force carries or whose files cannot be read: " + list +
		". The engineer is not started until they can be read; the unit is held and the work to hand the engineer is kept."
	if notProvidedBefore(u, names) {
		background += " The user earlier answered that these credentials would not be provided."
	}
	raise := port.RaisePending{
		Subject:    port.PendingSubject{Project: s.Project, Item: unit},
		Kind:       port.PendingKindBlocker,
		Stops:      port.PendingStopsItem,
		Question:   "The credentials " + list + " that the plan of this unit names cannot be read. Have the files been placed in the credential directory?",
		Background: background,
		Options: []string{
			"Placed: the engine reads the credential directory again and releases the hold when every name is found.",
			"Not provided: the answer goes to the architect, who decides whether to change the plan, do it another way or end the unit.",
		},
		By: by,
	}
	hold := port.PlaceHold{Item: unit, Reason: string(flow.HoldAwaitingPending), Detail: list, By: by}
	mark := core.HoldMark{Credentials: slices.Clone(names)}
	if t := u.Flow.Train; t != nil && t.Open != nil && t.Open.Step == core.ReportStepAwaitingEngineer {
		mark.Report = t.Open.No
	}
	rec := u.Flow.Engine
	return core.Fragment{
		Ledger: []port.LedgerWrite{raise},
		Bound: []core.BoundWrite{
			{After: 0, Ledger: func(r []port.WriteResult) (port.LedgerWrite, error) {
				if len(r) < 1 {
					return nil, errNoResult
				}
				h := hold
				h.Awaiting = port.HoldAwaiting{Pending: r[0].Pending}
				return h, nil
			}},
			{After: 0, Flow: func(r []port.WriteResult) (core.FlowWrite, error) {
				if len(r) < 2 {
					return nil, errNoResult
				}
				out := rec
				out.Holds = maps.Clone(rec.Holds)
				if out.Holds == nil {
					out.Holds = map[port.HoldID]core.HoldMark{}
				}
				out.Holds[r[1].Hold] = mark
				return core.EngineRecordWrite{Unit: unit, Record: out}, nil
			}},
		},
	}
}
