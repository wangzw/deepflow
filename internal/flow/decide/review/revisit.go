package review

import (
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/dispatch"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// The options of the pending item raised when a unit's scheduled resumes
// reach their limit.
const (
	ChoiceContinue = "continue"
	ChoiceStop     = "stop"
)

const (
	inputLook   core.TableInput = "到点再看"
	inputResume core.TableInput = "到点恢复"

	rowLook           = "design-flow#实施中|到点再看"
	rowResume         = "design-flow#实施中|到点恢复"
	rowResumeLate     = "design-flow#迟到或重复的输入|到点恢复"
	rowLookImpossible = "design-flow#不会出现的输入|可以送审或报告、需要 worktree、到点再看"
	rowRevisitAnswer  = "design-flow#各状态通用的规定|engineer 的待定事项和用户的答复"
)

func registerRevisit(r *core.Rules) error {
	if err := r.Units.Add(inputLook, flow.UnitImplementing, core.WhereOwn, rowLook, looked); err != nil {
		return err
	}
	if err := r.Units.Add(inputResume, flow.UnitImplementing, core.WhereOwn, rowResume, resumed); err != nil {
		return err
	}
	for _, s := range append(slices.Clone(statesBeforeEnd), flow.UnitEnded) {
		if err := r.Units.Add(inputResume, s, core.WhereLate, rowResumeLate, discardResume); err != nil {
			return err
		}
	}
	for _, in := range []core.TableInput{"可以送审或报告", "需要 worktree", inputLook} {
		for _, s := range statesBeforeEnd {
			if err := r.Units.Add(in, s, core.WhereImpossible, rowLookImpossible, nil); err != nil {
				return err
			}
		}
	}
	return nil
}

func discardResume(*core.Snapshot, core.Input, core.ObjectRef) core.Plan {
	return core.Plan{Row: rowResumeLate, Verdict: core.VerdictDiscard}
}

// looked is the rule of 到点再看: the engineer returned the time of its next
// look.
func looked(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	run, ok := in.Payload.(core.RunInput)
	rv, isLook := run.Result.(*kinds.EngineerRevisit)
	unit := ids.ItemID(o.ID)
	u := s.Units[unit]
	if !ok || !isLook || u == nil {
		return stall(rowLook, "the input is not the end of an engineer run that wrote a look about a unit the snapshot holds")
	}
	rec := counted(u)
	rec.Key, rec.At, rec.Run = "", rv.At, run.Run
	p := core.Plan{Row: rowLook, Verdict: core.VerdictApply, Flow: dispatch.Returned(s, in)}
	limit := s.ProjectView.Policy.Loops.ScheduledResumes
	switch {
	case limit > 0 && rec.Resumes >= limit:
		p.Flow = append(p.Flow, cancelStale(u, unit)...)
		pendingAtLimit(s, u, unit, rec, engineBy(run.Run, "the scheduled resumes reached their limit")).AppendTo(&p)
	case !rv.At.After(s.Now):
		p.Flow = append(p.Flow, cancelStale(u, unit)...)
		p.Flow = append(p.Flow, takeLook(s, u, unit, rec, s.Now)...)
	default:
		rec.Key = core.RevisitTimerKey(unit)
		payload, err := json.Marshal(struct {
			Observed string `json:"observed"`
		}{rv.Observed})
		if err != nil {
			return stall(rowLook, "the observation cannot be written as a timer payload")
		}
		p.Flow = append(p.Flow,
			core.TimerWrite{Key: rec.Key, Kind: core.InputTimerRevisit, Object: o, At: rv.At, Payload: payload},
			recordWrite(u, unit, rec))
	}
	return p
}

// resumed is the rule of 到点恢复 in 实施中: the entry of the timer table
// fell due.
func resumed(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	t, ok := in.Payload.(core.TimerInput)
	unit := ids.ItemID(o.ID)
	u := s.Units[unit]
	if !ok || u == nil {
		return stall(rowResume, "the input is not a timer of a unit the snapshot holds")
	}
	rv := u.Flow.Engine.Revisit
	if rv == nil || rv.Key == "" || rv.Key != t.Key || !rv.At.Equal(t.Due) || superseded(s, unit, rv.Run) {
		return core.Plan{Row: rowResume, Verdict: core.VerdictDiscard}
	}
	p := core.Plan{Row: rowResume, Verdict: core.VerdictApply}
	p.Flow = takeLook(s, u, unit, counted(u), t.Due)
	return p
}

// takeLook counts one scheduled resume in rec, which first fell due at
// first when none was counted before, and hands the look to the engineer.
func takeLook(s *core.Snapshot, u *core.UnitView, unit ids.ItemID, rec core.Revisit, first time.Time) []core.FlowWrite {
	if rec.Resumes == 0 {
		rec.First = first
	}
	rec.Resumes++
	rec.Key = ""
	return []core.FlowWrite{engineerItem(unit, flow.EngineerItemScheduledLook, s.Now), recordWrite(u, unit, rec)}
}

// pendingAtLimit raises the pending item for the resumes that reached their
// limit and holds the unit for its answer; the look is kept without a key.
func pendingAtLimit(s *core.Snapshot, u *core.UnitView, unit ids.ItemID, rec core.Revisit, by port.By) core.Fragment {
	span := s.Now.Sub(rec.First).Round(time.Second)
	raise := port.RaisePending{
		Subject:  port.PendingSubject{Project: s.Project, Item: unit},
		Kind:     port.PendingKindDecision,
		Stops:    port.PendingStopsItem,
		Question: fmt.Sprintf("The engineer was resumed %d times to look again over %s. Continue?", rec.Resumes, span),
		Background: "The unit reached the limit of consecutive scheduled resumes. The engine schedules " +
			"no more until you answer; the unit is held meanwhile.",
		Options: []string{ChoiceContinue, ChoiceStop},
		By:      by,
	}
	return core.Fragment{
		Ledger: []port.LedgerWrite{raise},
		Bound: []core.BoundWrite{
			{After: 0, Ledger: func(r []port.WriteResult) (port.LedgerWrite, error) {
				if len(r) < 1 {
					return nil, errNoResult
				}
				return port.PlaceHold{
					Item: unit, Reason: string(flow.HoldAwaitingPending),
					Awaiting: port.HoldAwaiting{Pending: r[0].Pending}, By: by,
				}, nil
			}},
			{After: 0, Flow: func(r []port.WriteResult) (core.FlowWrite, error) {
				if len(r) < 1 {
					return nil, errNoResult
				}
				out := rec
				out.Pending = r[0].Pending
				return recordWrite(u, unit, out), nil
			}},
		},
	}
}

// RevisitAnswered is the unit's side of the user's answer to the pending
// item raised at the scheduled-resume limit. It is false when a answers
// another pending item or chooses anything else.
func RevisitAnswered(s *core.Snapshot, in core.Input, unit ids.ItemID, a flow.AnswerPending) (core.Plan, bool) {
	u := s.Units[unit]
	if u == nil || a.Choice != ChoiceContinue {
		return core.Plan{}, false
	}
	rv := u.Flow.Engine.Revisit
	if rv == nil || rv.Pending == "" || rv.Pending != a.Pending {
		return core.Plan{}, false
	}
	state, err := s.UnitState(unit)
	if err != nil || state == flow.UnitEnded {
		return core.Plan{}, false
	}
	p := core.Plan{Row: rowRevisitAnswer, Verdict: core.VerdictApply}
	by := port.By{
		Registrant: port.Registrant{Kind: port.RegistrantKindEngine},
		Cause:      port.Cause{Kind: port.CauseKindPending, Pending: a.Pending},
		Reason:     "the user answered to go on with the scheduled resumes",
	}
	for _, h := range u.Ledger.Holds {
		if h.ReleasedAt == nil && h.Reason == string(flow.HoldAwaitingPending) && h.Awaiting.Pending == a.Pending {
			p.Ledger = append(p.Ledger, releaseHold(h, by))
		}
	}
	rec := counted(u)
	rec.Resumes, rec.First, rec.Pending, rec.Key = 0, time.Time{}, "", ""
	switch {
	case state != flow.UnitImplementing || superseded(s, unit, rv.Run):
		p.Flow = append(p.Flow, cancelStale(u, unit)...)
		p.Flow = append(p.Flow, recordWrite(u, unit, rec))
	case rv.At.After(s.Now):
		rec.Key = core.RevisitTimerKey(unit)
		p.Flow = append(p.Flow,
			core.TimerWrite{
				Key: rec.Key, Kind: core.InputTimerRevisit,
				Object: core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}, At: rv.At,
			},
			recordWrite(u, unit, rec))
	default:
		p.Flow = append(p.Flow, takeLook(s, u, unit, rec, s.Now)...)
	}
	return p, true
}

// Look returns the unit's valid look-at time in 实施中: the engineer wrote
// it, it is still to be taken and the engineer has not run since.
func Look(s *core.Snapshot, unit ids.ItemID) (time.Time, bool) {
	u := s.Units[unit]
	if state, err := s.UnitState(unit); u == nil || err != nil || state != flow.UnitImplementing {
		return time.Time{}, false
	}
	rv := u.Flow.Engine.Revisit
	if rv == nil || rv.Key == "" || superseded(s, unit, rv.Run) {
		return time.Time{}, false
	}
	return rv.At, true
}

// counted returns the unit's look with the count started over when the
// unit was submitted since the count began.
func counted(u *core.UnitView) core.Revisit {
	var rec core.Revisit
	if rv := u.Flow.Engine.Revisit; rv != nil {
		rec = *rv
	}
	var latest ids.SubmissionID
	if sub := latestSubmission(u); sub != nil {
		latest = sub.ID
	}
	if rec.Submission != latest {
		rec.Submission, rec.Resumes, rec.First = latest, 0, time.Time{}
	}
	return rec
}

func recordWrite(u *core.UnitView, unit ids.ItemID, rec core.Revisit) core.FlowWrite {
	out := u.Flow.Engine
	out.Revisit = &rec
	return core.EngineRecordWrite{Unit: unit, Record: out}
}

// cancelStale removes the timer entry of an earlier look that is still in
// the table, which the write of a look with no timer would leave behind.
func cancelStale(u *core.UnitView, unit ids.ItemID) []core.FlowWrite {
	if u.Flow.NextLook == nil {
		return nil
	}
	return []core.FlowWrite{core.TimerWrite{
		Key: core.RevisitTimerKey(unit), Kind: core.InputTimerRevisit,
		Object: core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}, Cancelled: true,
	}}
}

// superseded reports whether an engineer run of the unit started after the
// run that wrote a look, which voids the look.
func superseded(s *core.Snapshot, unit ids.ItemID, wrote ids.RunID) bool {
	o := core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}
	written := s.Runs[wrote]
	for _, v := range s.Sessions {
		if v == nil || v.Role != port.SessionKindEngineer || v.Object != o || v.Latest == "" || v.Latest == wrote {
			continue
		}
		latest := s.Runs[v.Latest]
		if latest == nil || written == nil || latest.StartedAt.After(written.StartedAt) {
			return true
		}
	}
	return false
}
